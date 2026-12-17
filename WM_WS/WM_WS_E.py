import json
import os
import socket
import sys
import threading
import time
from decimal import Decimal, InvalidOperation
from cryptography.fernet import Fernet, InvalidToken
from kafka import KafkaConsumer, KafkaProducer

TOPIC_WS_COMMANDS = "wm_ws_commands"
TOPIC_WS_EVENTS = "wm_ws_events"

STX, ETX = 0x02, 0x03

if len(sys.argv) == 6:
    ip_kafka = sys.argv[1]
    ip_monitor = sys.argv[3]
    try:
        port_kafka = int(sys.argv[2])
        port_monitor = int(sys.argv[4])
        caudal_l_min = Decimal(sys.argv[5])
    except (ValueError, InvalidOperation) as error:
        print(f"Puerto o caudal no valido: {error}")
        sys.exit(1)
elif len(sys.argv) == 1 and os.environ.get("KAFKA_IP"):
    ip_kafka = os.environ["KAFKA_IP"]
    port_kafka = int(os.environ.get("KAFKA_PORT", 9092))
    ip_monitor = os.environ.get("MONITOR_IP", "127.0.0.1")
    port_monitor = int(os.environ.get("MONITOR_PORT", 6000))
    caudal_l_min = Decimal(os.environ.get("FLOW_RATE", "12.5"))
else:
    print("Usar: WM_WS_E.py <ip_kafka> <puerto_kafka> <ip_monitor> <puerto_monitor> <caudal_l_min>")
    sys.exit(1)

ID = ""
cipher = None
clave_simetrica_actual = None
cipher_lock = threading.Lock()

console_lock = threading.Lock()
PROMPT_TEXT = "Engine> "

id_operario = ""
current_request_id = None
tiempo = -1
sistema_habilitado = True
productor_kafka = None
irrigacion_stop = threading.Event()
irrigacion_stop.set()
irrigacion_thread = None
motivo_fin_riego = None
averia_engine = threading.Event()
monitor_socket = None
monitor_send_lock = threading.Lock()


def log_engine(mensaje: str) -> None:
    """Imprime telemetría o eventos en tiempo real sin romper la línea de entrada del usuario."""
    with console_lock:
        sys.stdout.write(f"\r\033[K{mensaje}\n{PROMPT_TEXT}")
        sys.stdout.flush()


# --- GESTIÓN DE CIFRADO SIMÉTRICO ---
def establecer_clave_simetrica(clave_b64: str) -> None:
    global cipher, clave_simetrica_actual
    with cipher_lock:
        try:
            clave_limpia = clave_b64.strip()
            cipher = Fernet(clave_limpia.encode("utf-8"))
            clave_simetrica_actual = clave_limpia
            log_engine(f"[SEGURIDAD] Clave simétrica activa para {ID}. Canal cifrado operativo.")
        except Exception as e:
            cipher = None
            log_engine(f"[SEGURIDAD] Error configurando clave simétrica: {e}")


def revocar_clave_simetrica() -> None:
    global cipher, clave_simetrica_actual
    with cipher_lock:
        cipher = None
        clave_simetrica_actual = None
    detener_riego("CLAVE_REVOCADA")
    log_engine("[SEGURIDAD] Clave simétrica REVOCADA por Monitor/Central. WS fuera de servicio hasta re-autenticación.")


def enviar_kafka_cifrado(diccionario: dict) -> None:
    if productor_kafka is None or not ID:
        return
    with cipher_lock:
        cifrador = cipher
    if cifrador is None:
        log_engine("[SEGURIDAD] Mensaje descartado: no hay clave simétrica activa.")
        return
    try:
        plano = json.dumps(diccionario, ensure_ascii=False).encode("utf-8")
        token_cifrado = cifrador.encrypt(plano).decode("utf-8")
        envoltorio = {
            "ws_id": ID,
            "payload": token_cifrado,
        }
        productor_kafka.send(TOPIC_WS_EVENTS, value=json.dumps(envoltorio).encode("utf-8"))
    except Exception as e:
        log_engine(f"[KAFKA] Error enviando mensaje cifrado: {e}")


def descifrar_kafka_recibido(envoltorio: dict) -> dict | None:
    with cipher_lock:
        cifrador = cipher
    if cifrador is None:
        log_engine("[ERROR] Mensajes con WM_Central no comprensibles (sin clave simétrica activa).")
        return None
    payload_cifrado = envoltorio.get("payload")
    if not payload_cifrado:
        log_engine("[ERROR] Mensajes con WM_Central no comprensibles (mensaje sin cifrar rechazado).")
        return None
    try:
        datos_planos = cifrador.decrypt(payload_cifrado.encode("utf-8"))
        return json.loads(datos_planos.decode("utf-8"))
    except (InvalidToken, ValueError, UnicodeDecodeError):
        log_engine("[ERROR] Mensajes con WM_Central no comprensibles. Clave simétrica incorrecta o mensaje alterado.")
        if productor_kafka is not None and ID:
            aviso = {
                "ws_id": ID,
                "event": "KEY_ERROR",
                "message": f"Mensajes con WM_Central no comprensibles en {ID} (error de descifrado simétrico)",
                "ts": time.time(),
            }
            try:
                productor_kafka.send(TOPIC_WS_EVENTS, value=json.dumps(aviso).encode("utf-8"))
            except Exception:
                pass
        return None


# --- FUNCIONES TRAMAS ---
def lrc(data) -> int:
    r = 0
    for b in data:
        r ^= b
    return r


def empaquetar_trama(mensaje: str) -> bytes:
    datos = mensaje.encode("utf-8")
    return bytes([STX]) + datos + bytes([ETX, lrc(datos)])


def leer_byte(sock: socket.socket) -> int:
    b = sock.recv(1)
    if not b:
        raise ConnectionError("Conexion cerrada")
    return b[0]


def recibir_trama(sock: socket.socket) -> str:
    while leer_byte(sock) != STX:
        pass
    datos = bytearray()
    while True:
        b = leer_byte(sock)
        if b == ETX:
            break
        datos.append(b)
    if lrc(datos) != leer_byte(sock):
        raise ValueError("Error LRC. Trama corrupta.")
    return datos.decode("utf-8")


# --- LÓGICA DEL ENGINE ---
def detener_riego(motivo: str = "parada") -> None:
    global irrigacion_thread, motivo_fin_riego
    if isinstance(irrigacion_thread, threading.Thread) and irrigacion_thread.is_alive():
        motivo_fin_riego = motivo
    irrigacion_stop.set()
    if isinstance(irrigacion_thread, threading.Thread):
        irrigacion_thread.join()
        irrigacion_thread = None


def simular_averia() -> None:
    if averia_engine.is_set():
        return
    averia_engine.set()
    with monitor_send_lock:
        if monitor_socket is not None:
            try:
                monitor_socket.sendall(empaquetar_trama("KO"))
            except OSError:
                pass
    detener_riego("averia")
    log_engine(f"[AVERÍA {ID}] Avería simulada activada. Electroválvula cerrada.")


def imprimir_ayuda_engine() -> None:
    log_engine(
        f"--- MENÚ ENGINE ({ID}) ---\n"
        "Comandos: estado | averia | recuperar | on | off | stop | start [seg] | clave_falsa | clave <b64> | ayuda"
    )


def menu_operario() -> None:
    imprimir_ayuda_engine()
    while True:
        try:
            with console_lock:
                sys.stdout.write(f"\r\033[K{PROMPT_TEXT}")
                sys.stdout.flush()
            opcion = input().strip()
        except EOFError:
            time.sleep(5)
            continue
        if not opcion:
            imprimir_ayuda_engine()
            continue
        partes = opcion.split(maxsplit=1)
        comando = partes[0].lower()

        if comando in ("ayuda", "help", "menu"):
            imprimir_ayuda_engine()
        elif comando == "estado":
            regando = "SÍ" if (irrigacion_thread and irrigacion_thread.is_alive()) else "NO"
            hab = "HABILITADO (ON)" if sistema_habilitado else "BLOQUEADO (OFF)"
            av = "AVERIADO" if averia_engine.is_set() else "OK"
            with cipher_lock:
                clave_ok = "ACTIVA" if cipher is not None else "SIN CLAVE / REVOCADA"
            log_engine(f"[ESTADO {ID}] Sistema: {hab} | Hardware: {av} | Clave: {clave_ok} | Regando: {regando}")
        elif comando == "averia":
            simular_averia()
        elif comando == "recuperar":
            averia_engine.clear()
            log_engine(f"[RECUPERACIÓN {ID}] Avería resuelta. Estación operativa.")
        elif comando == "clave_falsa":
            establecer_clave_simetrica(Fernet.generate_key().decode("utf-8"))
            log_engine("[PRUEBA SEGURIDAD] Clave simétrica alterada localmente en Engine.")
        elif comando == "clave" and len(partes) == 2:
            establecer_clave_simetrica(partes[1])
        elif comando in ["on", "off", "stop"]:
            procesar_instruccion_kafka({"instruccion": comando.upper(), "id_operario": "MANUAL"})
        elif comando == "start":
            msg = {"instruccion": "START", "id_operario": "MANUAL"}
            if len(partes) > 1:
                try:
                    msg["tiempo"] = int(partes[1])
                except ValueError:
                    log_engine("[WARN] Duración inválida. Uso: start 30")
                    continue
            procesar_instruccion_kafka(msg)
        else:
            log_engine("[WARN] Comando no reconocido. Pulsa Enter o escribe 'ayuda' para ver las opciones.")

def procesar_trama_init(trama: str) -> bool:
    global ID
    if trama.startswith("INIT#"):
        partes = trama.split("#", 2)
        if len(partes) == 3 and partes[1] and partes[2]:
            ID = partes[1]
            establecer_clave_simetrica(partes[2])
            return True
    return False


def responder_heartbeat() -> None:
    global monitor_socket
    while True:
        if monitor_socket is None:
            try:
                ns = socket.create_connection((ip_monitor, port_monitor), timeout=5)
                trama_init = recibir_trama(ns)
                if not procesar_trama_init(trama_init):
                    raise ConnectionError("Trama INIT inválida")
                ns.settimeout(None)
                monitor_socket = ns
            except (OSError, ValueError, ConnectionError):
                time.sleep(5)
                continue
        try:
            peticion = recibir_trama(monitor_socket)
            if peticion == "HB":
                with monitor_send_lock:
                    estado = "KO" if averia_engine.is_set() else "OK"
                    monitor_socket.sendall(empaquetar_trama(estado))
            elif peticion.startswith("KEY#"):
                nueva_clave = peticion.split("#", 1)[1]
                establecer_clave_simetrica(nueva_clave)
            elif peticion == "REVOKE":
                revocar_clave_simetrica()
        except (ConnectionError, ValueError, OSError):
            if monitor_socket is not None:
                monitor_socket.close()
            monitor_socket = None
            time.sleep(5)


def enviar_telemetria(operario: str, segundo: int) -> None:
    volumen_acumulado = float((caudal_l_min * Decimal(segundo) / Decimal(60)).quantize(Decimal("0.000001")))
    total_txt = f"{tiempo}s" if tiempo != -1 else "ilimitado"
    log_engine(
        f"[RIEGO {ID}] Operario: {operario} | Tiempo: {segundo}s/{total_txt} | "
        f"Caudal: {caudal_l_min} L/min | Acumulado: {volumen_acumulado:.3f} L"
    )
    mensaje = {
        "ws_id": ID,
        "event": "FLOW",
        "request_id": current_request_id,
        "flow": float(caudal_l_min),
        "volume": volumen_acumulado,
        "ts": time.time(),
    }
    enviar_kafka_cifrado(mensaje)


def enviar_resumen_riego(operario: str, duracion_segundos: float, motivo_fin: str) -> None:
    duracion = round(duracion_segundos, 3)
    volumen = float((caudal_l_min * Decimal(str(duracion_segundos)) / Decimal(60)).quantize(Decimal("0.000001")))
    log_engine(f"[FIN RIEGO {ID}] Motivo: {motivo_fin} | Duración: {duracion:.1f}s | Total: {volumen:.3f} L")
    resumen = {
        "ws_id": ID,
        "event": "FINISHED",
        "request_id": current_request_id,
        "reason": motivo_fin,
        "duration": duracion,
        "volume": volumen,
        "ts": time.time(),
    }
    enviar_kafka_cifrado(resumen)


def bucle_riego(operario: str, duracion: int) -> None:
    inicio = time.monotonic()
    segundo = 0
    motivo_fin = "TIME"
    try:
        while duracion == -1 or segundo < duracion:
            siguiente_segundo = segundo + 1
            siguiente_envio = inicio + siguiente_segundo
            espera = max(0.0, siguiente_envio - time.monotonic())

            if irrigacion_stop.wait(espera):
                motivo_fin = motivo_fin_riego or "MANUAL"
                break
            segundo = siguiente_segundo
            enviar_telemetria(operario, segundo)
            if irrigacion_stop.is_set():
                motivo_fin = motivo_fin_riego or "MANUAL"
                break
    finally:
        enviar_resumen_riego(operario, time.monotonic() - inicio, motivo_fin)


def procesar_instruccion_kafka(mensaje: dict) -> None:
    global id_operario, tiempo, sistema_habilitado, irrigacion_thread, motivo_fin_riego, current_request_id

    with cipher_lock:
        if cipher is None:
            log_engine("[SEGURIDAD] Instrucción rechazada: estación sin clave simétrica activa.")
            return

    instruccion = mensaje.get("instruccion") or mensaje.get("command")
    operario = mensaje.get("id_operario") or mensaje.get("operator_id") or "MANUAL"
    duracion = mensaje.get("tiempo") or mensaje.get("duration", -1)
    req_id = mensaje.get("request_id")

    if not instruccion:
        return
    instruccion = instruccion.strip().upper()

    if instruccion == "START" and not sistema_habilitado:
        denial = {"ws_id": ID, "event": "DENIED", "request_id": req_id, "message": "Sistema OFF"}
        enviar_kafka_cifrado(denial)
        return

    match instruccion:
        case "ON" | "ACTIVATE":
            sistema_habilitado = True
            log_engine(f"[{ID}] Estación ACTIVADA (ON).")
        case "OFF" | "BLOCK":
            sistema_habilitado = False
            detener_riego("BLOQUEO")
            log_engine(f"[{ID}] Estación BLOQUEADA (Fuera de servicio).")
        case "STOP":
            detener_riego(mensaje.get("reason", "MANUAL"))
        case "START":
            detener_riego("REEMPLAZADO")
            motivo_fin_riego = None
            irrigacion_stop.clear()
            current_request_id = req_id
            id_operario = operario
            tiempo = duracion

            started_msg = {
                "ws_id": ID,
                "event": "STARTED",
                "request_id": current_request_id,
                "operator_id": id_operario,
                "duration": tiempo,
                "ts": time.time(),
            }
            enviar_kafka_cifrado(started_msg)
            log_engine(f"[INICIO RIEGO {ID}] Operario: {id_operario} | Duración límite: {tiempo}s")

            irrigacion_thread = threading.Thread(target=bucle_riego, args=(id_operario, tiempo), daemon=True)
            irrigacion_thread.start()


def escuchar_monitor() -> None:
    global monitor_socket
    while True:
        try:
            monitor_socket = socket.create_connection((ip_monitor, port_monitor), timeout=5)
            trama_init = recibir_trama(monitor_socket)
            if not procesar_trama_init(trama_init):
                raise ConnectionError("Monitor aún no autenticado o INIT inválido")
            monitor_socket.settimeout(None)
            break
        except (OSError, ValueError, ConnectionError):
            if monitor_socket is not None:
                monitor_socket.close()
            time.sleep(5)
    threading.Thread(target=responder_heartbeat, daemon=True).start()
    threading.Thread(target=menu_operario, daemon=True).start()


def escuchar_kafka() -> None:
    global productor_kafka
    brokers = [f"{ip_kafka}:{port_kafka}"]
    while True:
        try:
            productor_kafka = KafkaProducer(bootstrap_servers=brokers)
            consumidor = KafkaConsumer(
                TOPIC_WS_COMMANDS,
                bootstrap_servers=brokers,
                group_id=f"engine-{ID}",
                enable_auto_commit=True,
            )
            break
        except Exception as e:
            log_engine(f"[KAFKA] Esperando a Kafka en {ip_kafka}:{port_kafka} ({e}). Reintentando en 5s...")
            time.sleep(5)
    try:
        for registro in consumidor:
            if averia_engine.is_set():
                continue
            try:
                envoltorio = json.loads(registro.value.decode("utf-8"))
                if envoltorio.get("ws_id") == ID:
                    mensaje_descifrado = descifrar_kafka_recibido(envoltorio)
                    if mensaje_descifrado:
                        procesar_instruccion_kafka(mensaje_descifrado)
            except Exception:
                pass
    finally:
        detener_riego()
        consumidor.close()
        productor_kafka.close()
        if monitor_socket:
            monitor_socket.close()


escuchar_monitor()
escuchar_kafka()