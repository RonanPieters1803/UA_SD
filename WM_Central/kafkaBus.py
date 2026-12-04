import json,time

#### POSIBLES TOPICS DE KAFKA
TOPIC_FO_REQUESTS = "wm_fo_requests"    # FO      -> CENTRAL
TOPIC_FO_EVENTS = "wm_fo_events"        # CENTRAL -> FO
TOPIC_WS_COMMANDS = "wm_ws_commands"    # CENTRAL -> Engine
TOPIC_WS_EVENTS = "wm_ws_events"        # Engine  -> CENTRAL
TOPIC_WS_STATUS = "wm_ws_status"        # CENTRAL -> todos (estado de las WS)
ALL_TOPICS = [TOPIC_FO_REQUESTS, TOPIC_FO_EVENTS, TOPIC_WS_COMMANDS, TOPIC_WS_EVENTS, TOPIC_WS_STATUS]

class KafkaBus:
    def __init__(self, bootstrap, log): #inicializar kafka producer con bootstrap y log, con acks=all y retries=3
        from kafka import KafkaProducer
        self.bootstrap = bootstrap
        self.log = log
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"), #Crear un productor de Kafka que convierte los mensajes a JSON y los codifica en UTF-8
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
            acks="all",
            retries=3,
        )

    def ensure_topics(self): #Crear los topics de Kafka si no existen, ignorando el error si ya existen
        try:
            from kafka.admin import KafkaAdminClient, NewTopic
            from kafka.errors import TopicAlreadyExistsError
            admin = KafkaAdminClient(bootstrap_servers=self.bootstrap)
            try:
                admin.create_topics([NewTopic(t, 1, 1) for t in ALL_TOPICS])
            except TopicAlreadyExistsError:
                pass
            finally:
                admin.close()
        except Exception as e: #El broker puede tener auto-creación activada, en ese caso no hace falta crear los topics
            self.log(f"Error al crear topics: {e}")

    def publish(self,topic, payload, key=None): #Publicar un mensaje de forma asíncrona en un topic de Kafka, logueando el resultado
        future = self.producer.send(topic, payload, key=key)
        future.add_errback(lambda e: self.log(f"Error al publicar mensaje en {topic}: {e}"))

    def consume_forever(self, handler): #Bucle infinito que consume mensajes de Kafka y los pasa a un handler
        from kafka import KafkaConsumer
        while True:
            try:
                consumer = KafkaConsumer(
                    TOPIC_FO_REQUESTS, TOPIC_WS_EVENTS,
                    bootstrap_servers=self.bootstrap,
                    group_id="wm_central",
                    auto_offset_reset="latest", #Consume solo los mensajes nuevos, no los antiguos
                    enable_auto_commit=True,
                    value_deserializer=lambda b: b,
                )
                for rec in consumer:
                    try:
                        msg = json.loads(rec.value.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        self.log(f"Mensaje inválido en {rec.topic}, descartado")
                        continue
                    if isinstance(msg, dict):
                        handler(rec.topic, msg)
            except Exception as e:
                self.log(f"Consumidor de Kafka falló: {e}, reintentando en 3 segundos...")
                time.sleep(3)