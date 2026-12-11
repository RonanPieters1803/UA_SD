import json
import os
import socket
import ssl
import sys
import threading
import time
import urllib3
import requests

# Desactivar avisos por certificado autofirmado en WM_Registry (HTTPS)
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

if len(sys.argv) in (6, 7):
    port_monitor = int(sys.argv[1])
    ip_central = sys.argv[2]
    port_central = int(sys.argv[3])
    ID = sys.argv[4]
    localizacion = sys.argv[5]
    url_registry = sys.argv[6] if len(sys.argv) == 7 else os.environ.get("REGISTRY_URL", "https://localhost:8443")
elif len(sys.argv) == 1 and os.environ.get("WS_ID"):
    port_monitor = int(os.environ.get("MONITOR_PORT", 6000))
    ip_central = os.environ.get("CENTRAL_IP", "127.0.0.1")
    port_central = int(os.environ.get("CENTRAL_PORT", 5000))
    ID = os.environ["WS_ID"]
    localizacion = os.environ.get("WS_LOCATION", "Sin ubicacion")
    url_registry = os.environ.get("REGISTRY_URL", "https://localhost:8443")
else:
    print("Usar: WM_WS_M.py <puerto_monitor> <ip_central> <puerto_central> <ID> <localizacion> [url_registry]")
    sys.exit(1)

# CENTRAL_SSL: "auto" (intenta TLS y cae a TCP si Central no usa TLS), "1" (fuerza TLS), "0" (TCP plano)
CENTRAL_SSL_MODE = os.environ.get("CENTRAL_SSL", "auto").strip().lower()
AUTO_REGISTER = os.environ.get("AUTO_REGISTER", "1").strip() == "1"

DATA_DIR = os.environ.get("DATA_DIR", ".")
os.makedirs(DATA_DIR, exist_ok=True)
FICHERO_CREDENCIALES = os.path.join(DATA_DIR, f"credenciales_{ID}.json")

auth_token = None
token_expires_at = None
symmetric_key = None
credenciales_lock = threading.Lock()

resultado_autenticacion = ""
autenticacion_recibida = threading.Event()
intentar_auth_central = threading.Event()
cerrar_monitor = threading.Event()
engine_funcionando = threading.Event()
engine_averiado = threading.Event()
engine_averiado.set()
engine_recuperado_pendiente = threading.Event()

actualizar_clave_engine = threading.Event()
revocar_clave_engine = threading.Event()

conexion_central_activa = None
envio_central_lock = threading.Lock()

STX, ETX, ENQ, ACK, NACK, EOT = 0x02, 0x03, 0x05, 0x06, 0x15, 0x04


def conectar_socket_central(host: str, port: int, timeout: float = 5.0) -> socket.socket:
    """Abre conexión TCP y negocia TLS/SSL si está habilitado en WM_Central."""
    raw_sock = socket.create_connection((host, port), timeout=timeout)
    if CENTRAL_SSL_MODE == "0":
        return raw_sock

    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    try:
        return ctx.wrap_socket(raw_sock, server_hostname=host)
    except ssl.SSLError:
        raw_sock.close()
        if CENTRAL_SSL_MODE == "1":
            raise
        # En modo "auto", si Central aún escucha sin TLS, reintenta en TCP plano
        return socket.create_connection((host, port), timeout=timeout)


# --- PERSISTENCIA LOCAL DE CREDENCIALES DEL REGISTRY ---
def cargar_credenciales_locales() -> bool:
    global auth_token, token_expires_at
    if os.path.exists(FICHERO_CREDENCIALES):
        try:
            with open(FICHERO_CREDENCIALES, "r", encoding="utf-8") as f:
                data = json.load(f)
                if data.get("ws_id") == ID and data.get("auth_token"):
                    with credenciales_lock:
                        auth_token = data["auth_token"]
                        token_expires_at = data.get("expires_at")
                    intentar_auth_central.set()
                    exp_info = f" (expira: {token_expires_at})" if token_expires_at else ""
                    print(f"[INFO] Credenciales cargadas desde {FICHERO_CREDENCIALES}{exp_info}.")
                    return True
        except Exception as e:
            print(f"[WARN] No se pudieron leer las credenciales locales: {e}")
    return False


def guardar_credenciales_locales(token: str, expires_at: str | None = None):
    global auth_token, token_expires_at
    with credenciales_lock:
        auth_token = token
        token_expires_at = expires_at
    with open(FICHERO_CREDENCIALES, "w", encoding="utf-8") as f:
        json.dump(
            {
                "ws_id": ID,
                "location": localizacion,
                "auth_token": token,
                "expires_at": expires_at,
            },
            f,
            indent=2,
        )


def borrar_credenciales_locales():
    global auth_token, token_expires_at, symmetric_key
    with credenciales_lock:
        auth_token = None
        token_expires_at = None
        symmetric_key = None
    if os.path.exists(FICHERO_CREDENCIALES):
        os.remove(FICHERO_CREDENCIALES)


# --- COMUNICACIÓN HTTPS CON WM_REGISTRY ---
def registrar_en_registry() -> bool:
    print(f"[REGISTRY] Solicitando alta de {ID} ({localizacion}) en {url_registry}...")
    try:
        resp = requests.post(
            f"{url_registry}/api/ws/register",
            json={"ws_id": ID, "location": localizacion},
            verify=False,
            timeout=8,
        )
        data = resp.json()
        if resp.status_code in (200, 201) and data.get("auth_token"):
            exp = data.get("expires_at")
            guardar_credenciales_locales(data["auth_token"], exp)
            print(f"[REGISTRY] Alta completada (expira: {exp}). Guardado en {FICHERO_CREDENCIALES}.")
            intentar_auth_central.set()
            return True
        else:
            print(f"[REGISTRY] Alta denegada ({resp.status_code}): {data.get('error', data)}")
    except requests.RequestException:
        print("[ERROR] WM_Registry no responde.")
    except Exception as e:
        print(f"[ERROR] WM_Registry no responde ({e}).")
    return False


def renovar_token_en_registry():
    with credenciales_lock:
        token = auth_token
    if not token:
        print("[REGISTRY] No hay credenciales previas. Usa primero la opción 1 (Alta).")
        return
    print(f"[REGISTRY] Renovando token caducable para {ID} en {url_registry}...")
    try:
        resp = requests.put(
            f"{url_registry}/api/ws/{ID}",
            headers={"Authorization": f"Bearer {token}"},
            json={"location": localizacion, "renew_token": True},
            verify=False,
            timeout=8,
        )
        data = resp.json()
        if resp.status_code == 200 and data.get("auth_token"):
            exp = data.get("expires_at")
            guardar_credenciales_locales(data["auth_token"], exp)
            print(f"[REGISTRY] Token renovado correctamente (nueva expiración: {exp}).")
            reautenticar_en_central()
        else:
            print(f"[REGISTRY] Error renovando token ({resp.status_code}): {data.get('error', data)}")
    except requests.RequestException:
        print("[ERROR] WM_Registry no responde.")
    except Exception as e:
        print(f"[ERROR] WM_Registry no responde ({e}).")


def baja_en_registry():
    with credenciales_lock:
        token = auth_token
    if not token:
        print("[REGISTRY] Esta WS no tiene credenciales registradas localmente.")
        return
    try:
        resp = requests.delete(
            f"{url_registry}/api/ws/{ID}",
            headers={"Authorization": f"Bearer {token}"},
            verify=False,
            timeout=8,
        )
        if resp.status_code in (200, 204):
            borrar_credenciales_locales()
            revocar_clave_engine.set()
            intentar_auth_central.clear()
            with envio_central_lock:
                if conexion_central_activa is not None:
                    try:
                        conexion_central_activa.close()
                    except OSError:
                        pass
            print(f"[REGISTRY] Baja completada para {ID}. Credenciales eliminadas.")
        else:
            print(f"[REGISTRY] Error en baja ({resp.status_code}): {resp.text}")
    except requests.RequestException:
        print("[ERROR] WM_Registry no responde.")
    except Exception as e:
        print(f"[ERROR] WM_Registry no responde ({e}).")


def reautenticar_en_central():
    with credenciales_lock:
        token = auth_token
    if not token:
        print("[AUTH] No hay credenciales del Registry. Date de alta primero (opción 1).")
        return
    print("[AUTH] Solicitando autenticación y nueva clave simétrica en WM_Central...")
    intentar_auth_central.set()
    with envio_central_lock:
        if conexion_central_activa is not None:
            try:
                conexion_central_activa.close()
            except OSError:
                pass


def menu_monitor():
    while not cerrar_monitor.is_set():
        print(f"\n--- MENÚ MONITOR ({ID} - {localizacion}) ---")
        print("1. Alta en WM_Registry (HTTPS)")
        print("2. Autenticar / Re-autenticar en WM_Central")
        print("3. Renovar token en WM_Registry (PUT)")
        print("4. Baja en WM_Registry (HTTPS)")
        print("5. Ver estado actual de credenciales y claves")
        try:
            opcion = input("Monitor> ").strip()
        except EOFError:
            # Si se arranca en segundo plano sin stdin interactivo, mantener el proceso vivo
            while not cerrar_monitor.wait(5):
                pass
            return

        if opcion == "1":
            registrar_en_registry()
        elif opcion == "2":
            reautenticar_en_central()
        elif opcion == "3":
            renovar_token_en_registry()
        elif opcion == "4":
            baja_en_registry()
        elif opcion == "5":
            with credenciales_lock:
                t_ok = f"SÍ (expira: {token_expires_at or 'N/A'})" if auth_token else "NO"
                k_ok = "ACTIVA" if symmetric_key else "NO DISPONIBLE / REVOCADA"
            print(f"  Credencial Registry: {t_ok} | Clave Simétrica Central: {k_ok}")


# --- FUNCIONES DEL PROTOCOLO DE TRAMAS ---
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
        raise ValueError("Mensajes con WM_Central no comprensibles.")
    return datos.decode("utf-8", errors="replace")


# --- LÓGICA DE COMUNICACIÓN CON CENTRAL ---
def enviar_mensaje_central(conexion, mensaje):
    try:
        conexion.sendall(empaquetar_trama(mensaje))
        if leer_byte(conexion) == ACK:
            respuesta = recibir_trama(conexion)
            conexion.sendall(bytes([ACK]))
            return respuesta
    except ValueError as e:
        print(f"[ERROR] {e}")
    except Exception as e:
        print(f"[CENTRAL] Error enviando mensaje '{mensaje}': {e}")
    return None


def enviar_estado_central(conexion_central, estado):
    with envio_central_lock:
        return _enviar_estado_central_bloqueado(conexion_central, estado)


def _enviar_estado_central_bloqueado(conexion_central, estado):
    if conexion_central is None or conexion_central_activa is not conexion_central:
        return False
    resp = enviar_mensaje_central(conexion_central, estado)
    if resp == "KEY_REVOKED":
        manejar_revocacion_clave()
        return False
    return resp is not None


def manejar_revocacion_clave():
    global symmetric_key, resultado_autenticacion
    with credenciales_lock:
        symmetric_key = None
    resultado_autenticacion = "REVOKED"
    revocar_clave_engine.set()
    intentar_auth_central.clear()
    print("\n[ALERTA SEGURIDAD] WM_Central ha REVOCADO las claves de esta WS (Fuera de servicio).")
    print("[ALERTA SEGURIDAD] Usa la opción 2 del menú para volver a autenticarte.\n")


def enviar_heartbeat_central(conexion_central):
    last_ping = time.time()
    while not cerrar_monitor.wait(1):
        with envio_central_lock:
            now = time.time()
            if engine_recuperado_pendiente.is_set():
                estado_a_enviar = "LEAK_END"
            elif engine_averiado.is_set():
                estado_a_enviar = "LEAK"
            elif now - last_ping >= 15:
                estado_a_enviar = f"PING#{ID}"
                last_ping = now
            else:
                continue

            if _enviar_estado_central_bloqueado(conexion_central, estado_a_enviar):
                if estado_a_enviar == "LEAK_END":
                    engine_recuperado_pendiente.clear()
            else:
                break


def declarar_engine_averiado():
    engine_funcionando.clear()
    if not engine_averiado.is_set():
        engine_averiado.set()
        enviar_estado_central(conexion_central_activa, "LEAK")


def declarar_engine_recuperado(conexion_central):
    with envio_central_lock:
        if engine_averiado.is_set():
            engine_averiado.clear()
            engine_recuperado_pendiente.set()
            if _enviar_estado_central_bloqueado(conexion_central, "LEAK_END"):
                engine_recuperado_pendiente.clear()


def escuchar_central():
    global resultado_autenticacion, conexion_central_activa, symmetric_key
    reintento_auto_registro_hecho = False

    while not cerrar_monitor.is_set():
        if not intentar_auth_central.wait(timeout=1):
            continue

        with credenciales_lock:
            token_actual = auth_token

        if not token_actual:
            intentar_auth_central.clear()
            continue

        conexion_central = None
        try:
            with conectar_socket_central(ip_central, port_central, timeout=5) as central_socket:
                conexion_central = central_socket
                with envio_central_lock:
                    conexion_central_activa = central_socket

                central_socket.sendall(bytes([ENQ]))
                if leer_byte(central_socket) != ACK:
                    raise ConnectionError("No se recibió ACK tras ENQ")

                auth_msg = f"AUTH#{ID}#{token_actual}"
                respuesta = enviar_mensaje_central(central_socket, auth_msg)

                if respuesta and respuesta.startswith("OK#"):
                    reintento_auto_registro_hecho = False
                    nueva_clave = respuesta.split("#", 1)[1].strip()
                    with credenciales_lock:
                        symmetric_key = nueva_clave
                    resultado_autenticacion = "OK"
                    autenticacion_recibida.set()
                    actualizar_clave_engine.set()
                    modo_tls = "TLS/SSL" if isinstance(central_socket, ssl.SSLSocket) else "TCP"
                    print(f"[CENTRAL] Autenticación exitosa ({modo_tls}). Clave simétrica recibida.")

                    hb_thread = threading.Thread(
                        target=enviar_heartbeat_central,
                        args=(central_socket,),
                        daemon=True,
                    )
                    hb_thread.start()

                    if engine_averiado.is_set():
                        enviar_estado_central(central_socket, "LEAK")

                    hb_thread.join()
                    if resultado_autenticacion == "REVOKED":
                        continue
                    raise ConnectionError("Se perdió la conexión socket con la Central")
                else:
                    resultado_autenticacion = "KO"
                    autenticacion_recibida.set()
                    intentar_auth_central.clear()
                    print(f"[CENTRAL] Autenticación DENEGADA: {respuesta}.")
                    if AUTO_REGISTER and not reintento_auto_registro_hecho:
                        reintento_auto_registro_hecho = True
                        print("[AUTO] Token local inválido o caducado. Reintentando alta automática...")
                        borrar_credenciales_locales()
                        if registrar_en_registry():
                            continue
                    if respuesta and "caducado" in respuesta.lower():
                        print("[SUGERENCIA] Usa la opción 3 del menú para renovar el token o la 1 para re-registrar.")

        except (OSError, UnicodeError, ConnectionError, ssl.SSLError):
            if resultado_autenticacion != "REVOKED":
                print("[ERROR] Imposible conectar con WM_Central. Reintentando en 5 seg...")
        finally:
            with envio_central_lock:
                if conexion_central_activa is conexion_central:
                    conexion_central_activa = None
        time.sleep(5)


# --- SERVIDOR LOCAL PARA EL ENGINE ---
def servir_engine():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as servidor:
            servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            servidor.bind(("0.0.0.0", port_monitor))
            servidor.listen()
            servidor.settimeout(1)
            print(f"[ENGINE-SRV] Escuchando en puerto {port_monitor}. Esperando autenticación para aceptar Engine...")

            while not cerrar_monitor.is_set():
                if not autenticacion_recibida.wait(timeout=1):
                    continue
                if cerrar_monitor.is_set():
                    break
                try:
                    conexion, direccion = servidor.accept()
                except socket.timeout:
                    continue

                with conexion:
                    if cerrar_monitor.is_set():
                        break
                    try:
                        with credenciales_lock:
                            clave_actual = symmetric_key

                        if resultado_autenticacion == "OK" and clave_actual:
                            conexion.sendall(empaquetar_trama(f"INIT#{ID}#{clave_actual}"))
                            actualizar_clave_engine.clear()
                            print(f"[ENGINE-SRV] INIT (ID + Clave Simétrica) enviado a Engine en {direccion}.")
                            conexion.settimeout(1.5)

                            while not cerrar_monitor.is_set():
                                if revocar_clave_engine.is_set():
                                    conexion.sendall(empaquetar_trama("REVOKE"))
                                    revocar_clave_engine.clear()
                                    print("[ENGINE-SRV] Notificada revocación de clave al Engine.")

                                elif actualizar_clave_engine.is_set():
                                    with credenciales_lock:
                                        nueva_k = symmetric_key
                                    if nueva_k:
                                        conexion.sendall(empaquetar_trama(f"KEY#{nueva_k}"))
                                        actualizar_clave_engine.clear()
                                        print("[ENGINE-SRV] Nueva clave simétrica enviada en caliente al Engine.")

                                try:
                                    conexion.sendall(empaquetar_trama("HB"))
                                    estado_engine = recibir_trama(conexion)
                                except socket.timeout:
                                    print(f"[ENGINE-SRV] Engine {direccion} sin respuesta (averiado).")
                                    declarar_engine_averiado()
                                    break
                                except (ConnectionError, ValueError, OSError) as error:
                                    print(f"[ENGINE-SRV] Error comunicación con engine: {error}")
                                    declarar_engine_averiado()
                                    break

                                if estado_engine == "OK":
                                    engine_funcionando.set()
                                    if engine_averiado.is_set():
                                        print(f"[ENGINE-SRV] Engine {ID} restablecido.")
                                        declarar_engine_recuperado(conexion_central_activa)
                                elif estado_engine == "KO":
                                    print(f"[ENGINE-SRV] Engine {ID} averiado (KO).")
                                    declarar_engine_averiado()
                                    break

                                time.sleep(1)
                        else:
                            conexion.sendall(empaquetar_trama("ID no valida"))
                    except OSError as error:
                        print(f"[ENGINE-SRV] Error en conexión con engine: {error}")
                        declarar_engine_averiado()
                    finally:
                        engine_funcionando.clear()
    except OSError as error:
        print(f"[ENGINE-SRV] Error crítico en servidor: {error}")
        sys.exit(1)


def arranque_automatico():
    if not cargar_credenciales_locales() and AUTO_REGISTER:
        # Pequeño retardo escalonado por ID para no saturar WM_Registry al arrancar 20 contenedores a la vez
        try:
            num = int("".join(c for c in ID if c.isdigit()) or 0)
        except ValueError:
            num = 0
        time.sleep((num % 20) * 0.25)
        registrar_en_registry()


threading.Thread(target=servir_engine, daemon=True).start()
threading.Thread(target=escuchar_central, daemon=True).start()
threading.Thread(target=arranque_automatico, daemon=True).start()
menu_monitor()
if cerrar_monitor.is_set():
    sys.exit(1)