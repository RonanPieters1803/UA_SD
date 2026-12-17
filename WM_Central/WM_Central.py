import argparse
import json
import os
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
import uuid
import hmac
from collections import deque
from datetime import datetime, timedelta, timezone
from cryptography.fernet import Fernet, InvalidToken

from station import *
from monitorConnection import *
from kafkaBus import *
from database import DataBase
from auditoria import Auditoria

APP_NAME = "WM_Central"

#### POSIBLES TOPICS DE KAFKA
TOPIC_FO_REQUESTS = "wm_fo_requests"    # FO      -> CENTRAL
TOPIC_FO_EVENTS = "wm_fo_events"        # CENTRAL -> FO
TOPIC_WS_COMMANDS = "wm_ws_commands"    # CENTRAL -> Engine
TOPIC_WS_EVENTS = "wm_ws_events"        # Engine  -> CENTRAL
TOPIC_WS_STATUS = "wm_ws_status"        # CENTRAL -> todos (estado de las WS)
ALL_TOPICS = [TOPIC_FO_REQUESTS, TOPIC_FO_EVENTS, TOPIC_WS_COMMANDS, TOPIC_WS_EVENTS, TOPIC_WS_STATUS]

#### ESTADOS DE LAS ESTACIONES
AVAILABLE = "DISPONIBLE"
WATERING = "REGANDO"
LEAK = "FUGA"
OUT_OF_SERVICE = "FUERA_DE_SERVICIO"
OFFLINE = "DESCONECTADA"

#### DURACIONES POR DEFECTO
DEFAULT_DURATION = 30
MAX_DURATION = 3600
AUTH_TIMEOUT = 10
IDLE_TIMEOUT = 30
STATUS_PERIOD = 2
COMMAND_DELAY = float(os.environ.get("COMMAND_DELAY", 4))
REGISTRY_PERIOD = 4

REASON_TEXT = {
    "TIME": "límite de tiempo alcanzado",
    "MANUAL": "parada manual en la estación",
    "FUGA": "fuga detectada",
    "BLOQUEO": "WS puesta fuera de servicio por CENTRAL",
    "DESCONEXION": "WS desconectada",
    "REVOCACION": "claves revocadas por CENTRAL",
}

INTERNAL_OPERATORS = {"CENTRAL", "MANUAL"}

#### CARACTERES DEL SOCKET
STX, ETX, ENQ, ACK, NACK, EOT = 0x02, 0x03, 0x05, 0x06, 0x15, 0x04

def registry_ssl_context():
    return ssl.create_default_context()

def verificar_token_en_registry(ws_id: str, auth_token: str) -> tuple[bool, str, str]:
    """Consulta WM_Registry por HTTPS/HTTP si el token no está en la BD local."""
    registry_url = os.environ.get("REGISTRY_URL", "").rstrip("/")
    if not registry_url:
        return False, "WS no registrada en WM_Registry", ""

    url = f"{registry_url}/api/ws/{ws_id}/verify"
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {auth_token}"}, method="GET")
    ctx = registry_ssl_context()
    try:
        with urllib.request.urlopen(req, timeout=5, context=ctx) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            if data.get("ok"):
                return True, data.get("location", ws_id), data.get("expires_at", "")
    except urllib.error.HTTPError as e:
        if e.code >= 500:
            return None, "WM_Registry no responde", ""
        try:
            return False, json.loads(e.read().decode("utf-8")).get("error", "WS no registrada en WM_Registry"), ""
        except Exception:
            return False, "WS no registrada en WM_Registry", ""
    except Exception:
        return None, "WM_Registry no responde", ""
    return False, "WS no registrada en WM_Registry", ""


def ensure_certificate(cert_path, key_path):
    """Genera un certificado autofirmado para el canal Central <-> WS si no existe."""
    if os.path.exists(cert_path) and os.path.exists(key_path):
        return
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    os.makedirs(os.path.dirname(cert_path) or ".", exist_ok=True)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "wm-central")])
    now = datetime.now(timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now).not_valid_after(now + timedelta(days=365))
            .sign(key, hashes.SHA256()))
    with open(key_path, "wb") as f:
        f.write(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                  serialization.NoEncryption()))
    with open(cert_path, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))


def lrc(data: bytes) -> int:
    r = 0
    for b in data:
        r ^= b
    return r


def build_frame(text: str) -> bytes:
    data = text.encode("utf-8")
    return bytes([STX]) + data + bytes([ETX, lrc(data)])


def normalize_duration(value):
    try:
        d = int(value)
    except (TypeError, ValueError):
        return DEFAULT_DURATION
    return d if 0 < d <= MAX_DURATION else DEFAULT_DURATION


class Central:
    def __init__(self, db: DataBase, bus):
        self.db = db
        self.bus = bus
        self.lock = threading.RLock()
        self.stations = {}
        self.messages = deque(maxlen=200)
        self.weather_alerts = set()
        self.keys = {}            # Caché en memoria sincronizada con SQLite: ws_id -> clave Fernet
        self.auditoria = Auditoria(db.path)
        self.weather = {}
        self.comm_errors = set()     # WS con mensajes no comprensibles
        self.revoked = set()         # WS con la clave revocada (fuera de servicio)
        self.weather_error = ""      # incidencia notificada por WM_W
        self.registry = None         # {ws_id: datos} según WM_Registry; None = sin datos
        self.registry_down = False
        self.last_states = {}        # para auditar cambios de estado
        self.auth_time = {}
        self.operator_ips = {}       # IP que declare cada FO en sus peticiones
        self.db.execute("CREATE TABLE IF NOT EXISTS weather_state (ws_id TEXT PRIMARY KEY, data TEXT)")
        self._load_stations()
        self._load_weather()

    #### FUNCIONES ÚTILES
    def log(self, text):
        line = f"[{datetime.now().strftime('%H:%M:%S')}] {text}"
        with self.lock:
            self.messages.append(line)
        print(line, flush=True)

    def _publish(self, topic, payload, key=None):
        try:
            self.bus.publish(topic, payload, key=key)
        except Exception as e:
            self.log(f"Error publicando en {topic}: {e}")

    def _load_stations(self):
        for row in self.db.query("SELECT id, location, blocked, symmetric_key FROM watering_stations"):
            self.stations[row["id"]] = Station(row["id"], row["location"], bool(row["blocked"]))
            if row["symmetric_key"]:
                self.keys[row["id"]] = row["symmetric_key"]
        self.log(f"Central iniciada: {len(self.stations)} WS en BD")

    def _load_weather(self):
        """Recupera clima y alertas tras un reinicio (WM_W solo notifica los cambios)."""
        for row in self.db.query("SELECT ws_id, data FROM weather_state"):
            data = json.loads(row["data"])
            self.weather[row["ws_id"]] = data
            if data.get("alert"):
                self.weather_alerts.add(row["ws_id"])

    def _sync_station_from_db(self, ws_id: str) -> Station | None:
        """Sincroniza una WS dada de alta en WM_Registry si aún no estaba cargada en memoria."""
        rows = self.db.query(
            "SELECT id, location, blocked, symmetric_key FROM watering_stations WHERE id = ?",
            (ws_id,),
        )
        if not rows:
            return None
        row = rows[0]
        st = self.stations.get(ws_id)
        if st is None:
            st = Station(row["id"], row["location"], bool(row["blocked"]))
            self.stations[ws_id] = st
        else:
            st.location = row["location"]
            st.blocked = bool(row["blocked"])
        if row["symmetric_key"]:
            self.keys[ws_id] = row["symmetric_key"]
        else:
            self.keys.pop(ws_id, None)
        return st

    def _get_active_key(self, ws_id: str) -> str | None:
        clave = self.db.obtener_clave_simetrica(ws_id)
        if clave:
            self.keys[ws_id] = clave
        else:
            self.keys.pop(ws_id, None)
        return clave

    def add_operators(self, ids):
        for op in ids:
            op = op.strip()
            if op:
                self.db.execute("INSERT OR IGNORE INTO operators(id, name) VALUES (?, ?)", (op, op))
        self.log(
            "Operarios dados de alta: "
            + ", ".join(r["id"] for r in self.db.query("SELECT id FROM operators ORDER BY id"))
        )

    def add_operator(self, op_id):
        op_id = str(op_id).strip()
        if (
            not op_id
            or len(op_id) > 32
            or not op_id.replace("_", "").replace("-", "").isalnum()
            or op_id.upper() in INTERNAL_OPERATORS
        ):
            return False, "ID de operario no válido"
        cur = self.db.execute("INSERT OR IGNORE INTO operators(id, name) VALUES (?, ?)", (op_id, op_id))
        if cur.rowcount == 0:
            return False, f"El operario {op_id} ya existe"
        self.log(f"Operario dado de alta por API: {op_id}")
        return True, f"Operario {op_id} creado"

    def operator_exists(self, id):
        return bool(self.db.query("SELECT 1 FROM operators WHERE id = ?", (id,)))

    #### Auditoría
    def audit(self, who, ip, action, detail=""):
        if self.auditoria is None:
            return
        try:
            self.auditoria.registrar(who, ip, action, detail)
        except Exception as e:
            self.log(f"Error guardando auditoría: {e}")

    @staticmethod
    def _ip(conn):
        try:
            return conn.sock.getpeername()[0]
        except (OSError, AttributeError):
            return "-"

    #### Métodos que usa API_Central
    def estado(self):
        return self.panel_state()

    def operadores(self):
        with self.lock:
            active = {st.session["operator_id"]: st.ws_id for st in self.stations.values() if st.session}
        return [
            {"operator_id": r["id"], "watering_ws": active.get(r["id"])}
            for r in self.db.query("SELECT id FROM operators ORDER BY id")
        ]

    def alerta_climatica(self, ws_id, active, reason=""):
        with self.lock:
            st = self.stations.get(ws_id) or self._sync_station_from_db(ws_id)
            if st is None:
                return False
            if active == (ws_id in self.weather_alerts):
                return True
            if active:
                self.weather_alerts.add(ws_id)
                self._abort_pending(st, "alerta climática")
                if not st.session:
                    self.send_command(ws_id, "BLOCK")
                self.log(f"{ws_id}: ALERTA climática de WM_W ({reason})")
            else:
                self.weather_alerts.discard(ws_id)
                if not st.blocked and not st.session:
                    self.send_command(ws_id, "ACTIVATE")
                self.log(f"{ws_id}: FIN de la alerta climática")
            self.publish_status()
            return True

    def cambiar_estado(self, ws_id, action):
        ok, _ = self.admin_command(action, ws_id)
        return ok

    def revocar_clave(self, ws_id):
        with self.lock:
            st = self.stations.get(ws_id) or self._sync_station_from_db(ws_id)
            if st is None:
                return False
            self._abort_pending(st, "claves de la WS revocadas")
            self._close_session(st, "REVOCACION")
            self.send_command(ws_id, "BLOCK")     # cifrado con la clave antigua, antes de borrarla
            self.keys.pop(ws_id, None)
            self.db.revocar_clave_ws(ws_id)
            self.revoked.add(ws_id)
            self.comm_errors.discard(ws_id)
            self.publish_status()
            self.log(f"{ws_id}: clave simétrica REVOCADA (WS fuera de servicio)")
            return True

    #### Eventos para FO
    def fo_event(self, operator_id, request_id, ws_id, event, msg, final=False, log=True, **extra):
        if log:
            self.log(f"[{operator_id}] {ws_id}: {msg}")
        if operator_id in INTERNAL_OPERATORS:
            return
        payload = {
            "request_id": request_id,
            "operator_id": operator_id,
            "ws_id": ws_id,
            "event": event,
            "message": msg,
            "final": final,
            "ts": time.time(),
        }
        payload.update(extra)
        self._publish(TOPIC_FO_EVENTS, payload)

    def deny(self, operator_id, request_id, ws_id, message):
        self.audit(operator_id, self.operator_ips.get(operator_id, "-"), "RIEGO_DENEGADO", f"WS={ws_id}: {message}")
        self.fo_event(operator_id, request_id, ws_id, "DENIED", f"Riego DENEGADO: {message}", final=True)

    def send_command(self, ws_id, command, **extra):
        """Publica comandos hacia WM_WS_E cifrados con la clave simétrica de esa estación."""
        clave_b64 = self._get_active_key(ws_id)
        if not clave_b64:
            self.log(f"{ws_id}: comando '{command}' no enviado (sin clave simétrica activa)")
            return

        payload = {"ws_id": ws_id, "command": command, "ts": time.time()}
        payload.update(extra)
        try:
            cipher = Fernet(clave_b64.encode("utf-8"))
            plano = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            envoltorio = {
                "ws_id": ws_id,
                "payload": cipher.encrypt(plano).decode("utf-8"),
            }
            self._publish(TOPIC_WS_COMMANDS, envoltorio, key=ws_id)
        except Exception as e:
            self.log(f"{ws_id}: error cifrando comando '{command}': {e}")

    #### Estados del WS
    def snapshot(self):
        with self.lock:
            # Sincronizar estaciones nuevas registradas recientemente en WM_Registry
            db_ids = {r["id"] for r in self.db.query("SELECT id FROM watering_stations")}
            for ws_id in db_ids - set(self.stations.keys()):
                self._sync_station_from_db(ws_id)

            rows = {r["id"]: r for r in self.db.query(
                "SELECT id, auth_token, token_expires_at FROM watering_stations")}
            out = []
            for st in sorted(self.stations.values(), key=lambda s: s.ws_id):
                s = st.session
                tiene_clave = st.ws_id in self.keys
                row = rows.get(st.ws_id)
                registrada = bool(row and row["auth_token"])
                expira = row["token_expires_at"] if row else None
                if self.registry is not None:
                    reg = self.registry.get(st.ws_id)
                    registrada = bool(reg and reg.get("registered"))
                    expira = reg.get("token_expires_at") if reg else None
                out.append({
                    "ws_id": st.ws_id,
                    "location": st.location,
                    "status": self._estado_visible(st),
                    "registered": registrada,
                    "connected": st.connected,
                    "active": st.connected and tiene_clave and not st.blocked,
                    "token": self._estado_token(registrada, expira),
                    "token_expires_at": expira,
                    "has_key": tiene_clave,
                    "revoked": st.ws_id in self.revoked,
                    "comm_error": st.ws_id in self.comm_errors,
                    "blocked": st.blocked,
                    "weather_alert": st.ws_id in self.weather_alerts,
                    "flow": round(st.flow, 1) if s else 0.0,
                    "volume": round(st.volume, 1) if s else 0.0,
                    "operator_id": s["operator_id"] if s else None,
                    "elapsed": int(time.time() - s["started"]) if s else 0,
                })
            # WS dadas de alta en WM_Registry que aún no se han autenticado
            for ws_id, reg in sorted((self.registry or {}).items()):
                if ws_id not in self.stations and reg.get("registered"):
                    out.append({
                        "ws_id": ws_id, "location": reg.get("location", ""), "status": OFFLINE,
                        "registered": True, "connected": False, "active": False,
                        "token": self._estado_token(True, reg.get("token_expires_at")),
                        "token_expires_at": reg.get("token_expires_at"), "has_key": False,
                        "revoked": False, "comm_error": False, "blocked": False,
                        "weather_alert": False, "flow": 0.0, "volume": 0.0,
                        "operator_id": None, "elapsed": 0,
                    })
            return out

    def _estado_visible(self, st):
        if st.ws_id in self.revoked:
            return OUT_OF_SERVICE
        status = st.status
        if status == AVAILABLE and (st.ws_id in self.weather_alerts or st.ws_id in self.comm_errors
                                    or st.ws_id not in self.keys):
            return OUT_OF_SERVICE
        return status

    @staticmethod
    def _estado_token(registrada, expira):
        if not registrada:
            return "SIN_TOKEN"
        try:
            exp = datetime.fromisoformat(expira)
            return "CADUCADO" if exp <= datetime.now(exp.tzinfo) else "VIGENTE"
        except (TypeError, ValueError):
            return "VIGENTE"

    def incidencias(self, stations):
        out = []
        for s in stations:
            ws = s["ws_id"]
            if s["comm_error"]:
                out.append(f"Imposible conectar con WS {ws}. Mensajes no comprensibles.")
            elif s["revoked"]:
                out.append(f"WS {ws} no disponible. WS fuera de servicio (claves revocadas).")
            elif s["status"] == LEAK:
                out.append(f"WS {ws} no disponible. Fuga detectada.")
            elif s["status"] == OFFLINE:
                out.append(f"Imposible conectar con WS {ws}. Estación desconectada.")
            elif s["status"] == OUT_OF_SERVICE:
                motivo = " (alerta climática)" if s["weather_alert"] else ""
                out.append(f"WS {ws} no disponible. WS fuera de servicio{motivo}.")
        if self.weather_error:
            out.append(self.weather_error)
        if self.registry_down:
            out.append("WM_Registry no responde.")
        return out

    def refresh_registry(self):
        url = os.environ.get("REGISTRY_URL", "").rstrip("/")
        if not url:
            return
        try:
            ctx = registry_ssl_context()
            with urllib.request.urlopen(f"{url}/api/ws", timeout=3, context=ctx) as resp:
                data = {s["ws_id"]: s for s in json.load(resp)["stations"]}
            down = False
        except Exception:
            data, down = None, True
        with self.lock:
            if down != self.registry_down:
                self.log("WM_Registry no responde." if down else "Conexión con WM_Registry restablecida.")
                self.audit("CENTRAL", "-", "ERROR" if down else "RESTAURACION", "WM_Registry")
            self.registry, self.registry_down = data, down

    def set_weather_error(self, message, ip):
        with self.lock:
            if message == self.weather_error:
                return
            self.weather_error = message
            self.log(message or "Conexión con OpenWeather restablecida.")
        self.audit("WM_W", ip, "ERROR_CLIMA" if message else "CLIMA_RESTABLECIDO", message)

    def audit_states(self):
        with self.lock:
            for s in self.snapshot():
                ws, new = s["ws_id"], s["status"]
                old = self.last_states.get(ws)
                if old != new:
                    self.last_states[ws] = new
                    if old is not None:
                        st = self.stations.get(ws)
                        self.audit(ws, self._ip(st.conn) if st else "-", "CAMBIO_ESTADO", f"{old} -> {new}")

    def publish_status(self):
        self.audit_states()
        self._publish(TOPIC_WS_STATUS, {"ts": time.time(), "stations": self.snapshot()}, key="ALL")

    def panel_state(self):
        stations = self.snapshot()
        summary = {}
        for s in stations:
            summary[s["status"]] = summary.get(s["status"], 0) + 1
        with self.lock:
            messages = list(self.messages)[-80:]
        return {"stations": stations, "summary": summary, "messages": messages,
                "errors": self.incidencias(stations)}

    def unavailable_reason(self, st):
        if not st.connected:
            return "la WS está desconectada"
        if self._get_active_key(st.ws_id) is None:
            return "la WS no tiene clave simétrica activa (pendiente de autenticación o revocada)"
        if st.leak:
            return "la WS presenta una fuga"
        if st.blocked:
            return "la WS está fuera de servicio"
        if st.ws_id in self.weather_alerts:
            return "la WS está fuera de servicio por alerta climática"
        if st.session or st.pending:
            return "la WS está ocupada con otro riego"
        return None

    ### Registrar/autenticar WS
    def authenticate_ws_session(self, ws_id: str, token: str, conn) -> tuple[bool, str]:
        # Fuera del cerrojo: consultar al Registry no debe parar la Central
        reg_ok, info, expires_at = verificar_token_en_registry(ws_id, token)
        with self.lock:
            if reg_ok:
                self.db.execute(
                    "INSERT OR IGNORE INTO watering_stations (id, location, blocked, registered_at) VALUES (?, ?, 0, ?)",
                    (ws_id, info, datetime.now().isoformat(timespec="seconds")),
                )
                self.db.execute(
                    "UPDATE watering_stations SET location = ?, auth_token = ?, token_expires_at = ? WHERE id = ?",
                    (info, token, expires_at or None, ws_id),
                )
            if reg_ok is False and os.environ.get("REGISTRY_URL"):
                ok, resultado = False, info      # baja, token erróneo o caducado
            else:
                ok, resultado = self.db.autenticar_ws(ws_id, token)

            if not ok:
                self.log(f"{ws_id}: autenticación DENEGADA ({resultado})")
                self.audit(ws_id, self._ip(conn), "AUTH_DENEGADA", resultado)
                return False, resultado

            st = self._sync_station_from_db(ws_id)
            if st is None:
                return False, "WS no encontrada en BD tras autenticación"

            self.keys[ws_id] = resultado
            old = st.conn
            st.conn = conn
            conn.ws_id = ws_id
            st.leak = False
            st.flow = st.volume = 0.0

            if old is not None and old is not conn:
                self.log(f"{ws_id}: nueva conexión sustituye a una anterior")
                old.close()

            self.log(f"{ws_id}: autenticada y clave simétrica generada ('{st.location}')")
            self.revoked.discard(ws_id)
            self._comm_ok(ws_id)
            self.auth_time[ws_id] = time.time()
            # El Engine recibe la clave nueva a través del Monitor: esperar antes de ordenarle nada
            t = threading.Timer(COMMAND_DELAY, self._sync_engine, args=(ws_id, conn))
            t.daemon = True
            t.start()
            self.audit(ws_id, self._ip(conn), "AUTENTICACION", st.location)
            self.publish_status()
            return True, resultado

    def _sync_engine(self, ws_id, conn):
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None or st.conn is not conn or st.session:
                return
            blocked = st.blocked or ws_id in self.weather_alerts
            self.send_command(ws_id, "BLOCK" if blocked else "ACTIVATE")

    #### Incidencias de comunicación cifrada
    def _comm_error(self, ws_id):
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None or ws_id in self.comm_errors:
                return
            if time.time() - self.auth_time.get(ws_id, 0) < COMMAND_DELAY:
                return      # el Engine aún puede estar cambiando de clave
            self.comm_errors.add(ws_id)
            text = f"Imposible conectar con WS {ws_id}. Mensajes no comprensibles."
            self.log(text)
            self.audit(ws_id, self._ip(st.conn), "ERROR_CIFRADO", text)
            self._abort_pending(st, "mensajes con la WS no comprensibles")
            self.publish_status()

    def _comm_ok(self, ws_id):
        with self.lock:
            if ws_id in self.comm_errors:
                self.comm_errors.discard(ws_id)
                self.log(f"Comunicación con WS {ws_id} restablecida.")
                st = self.stations.get(ws_id)
                self.audit(ws_id, self._ip(st.conn) if st else "-", "COMUNICACION_RESTABLECIDA")

    def ws_disconnected(self, ws_id, conn):
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None or st.conn is not conn:
                return
            st.conn = None
            st.leak = False
            self.log(f"{ws_id}: DESCONECTADA")
            self.audit(ws_id, self._ip(conn), "DESCONEXION")
            self._abort_pending(st, "la WS se ha desconectado")
            self._close_session(st, "DESCONEXION")
            st.flow = st.volume = 0.0
            self.publish_status()

    #### Mensajes de monitor
    def handle_monitor_message(self, text, conn):
        parts = text.split("#", 2)
        op = parts[0].strip().upper()

        if op == "AUTH":
            if len(parts) < 3 or not parts[1].strip() or not parts[2].strip():
                return "KO#formato esperado AUTH#id#token", False
            ok, info = self.authenticate_ws_session(parts[1].strip(), parts[2].strip(), conn)
            return (f"OK#{info}" if ok else f"KO#{info}"), ok

        if op == "API":
            if len(parts) < 3:
                return "KO", False
            return self.handle_api(parts[1], parts[2]), False   # False = cierra tras responder
            
        if conn.ws_id is None:
            return "KO#no autenticado", False

        if len(parts) > 1 and parts[1].strip() != conn.ws_id:
            return "KO#id no coincide con la sesión", True

        # Verificar si la clave simétrica sigue activa en BD (detección de revocación)
        if self._get_active_key(conn.ws_id) is None:
            return "KEY_REVOKED", False

        if op == "PING":
            return "OK", True
        if op == "LEAK":
            self.on_leak(conn.ws_id)
            return "OK", True
        if op == "LEAK_END":
            self.on_leak_end(conn.ws_id)
            return "OK", True
        
        return f"KO#operación desconocida {op}", True

    def on_leak(self, ws_id):
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None or st.leak:
                return
            st.leak = True
            self.log(f"{ws_id}: FUGA detectada")
            self.audit(ws_id, self._ip(st.conn), "FUGA")
            self._abort_pending(st, "fuga detectada en la WS")
            if st.session:
                self._close_session(st, "FUGA")
                self.send_command(ws_id, "STOP", reason="FUGA")
            self.publish_status()

    def on_leak_end(self, ws_id):
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None or not st.leak:
                return
            st.leak = False
            self.audit(ws_id, self._ip(st.conn), "FIN_FUGA")
            self.log(f"{ws_id}: avería resuelta, la WS vuelve a estar {st.status}")
            self.publish_status()

    #### Eventos de riego
    def start_irrigation(self, request_id, operator_id, ws_id, duration):
        with self.lock:
            duration = normalize_duration(duration)
            self.fo_event(operator_id, request_id, ws_id, "STEP", "Solicitud de riego recibida en CENTRAL")
            if operator_id not in INTERNAL_OPERATORS and not self.operator_exists(operator_id):
                return self.deny(operator_id, request_id, ws_id, "operario no registrado")
            st = self.stations.get(ws_id) if isinstance(ws_id, str) else None
            if st is None:
                return self.deny(operator_id, request_id, ws_id, "WS desconocida")
            self.fo_event(operator_id, request_id, ws_id, "STEP", "Operario validado")
            reason = self.unavailable_reason(st)
            if reason:
                return self.deny(operator_id, request_id, ws_id, reason)
            self.fo_event(
                operator_id, request_id, ws_id, "STEP", "WS disponible. Solicitando autorización a la estación"
            )
            timer = threading.Timer(AUTH_TIMEOUT, self._auth_timeout, args=(ws_id, request_id))
            timer.daemon = True
            st.pending = {
                "request_id": request_id,
                "operator_id": operator_id,
                "duration": duration,
                "timer": timer,
            }
            timer.start()
            self.send_command(
                ws_id, "START", request_id=request_id, operator_id=operator_id, duration=duration
            )

    def _auth_timeout(self, ws_id, request_id):
        with self.lock:
            st = self.stations.get(ws_id)
            if st and st.pending and st.pending["request_id"] == request_id:
                self._abort_pending(st, "la WS no respondió a la solicitud de autorización")
                self.send_command(ws_id, "STOP", reason="TIMEOUT")

    def _abort_pending(self, st, message):
        p = st.pending
        if not p:
            return
        p["timer"].cancel()
        st.pending = None
        self.deny(p["operator_id"], p["request_id"], st.ws_id, message)

    def _open_session(self, st, request_id, operator_id, duration):
        st.session = {
            "request_id": request_id,
            "operator_id": operator_id,
            "started": time.time(),
            "duration": duration,
        }
        st.flow = st.volume = 0.0

    def _close_session(self, st, reason, volume=None):
        s = st.session
        if not s:
            return
        if volume is not None:
            st.volume = max(st.volume, float(volume))
        ended = time.time()
        duration = ended - s["started"]
        total = st.volume
        st.session = None
        st.flow = st.volume = 0.0
        if st.ws_id in self.weather_alerts:
            self.send_command(st.ws_id, "BLOCK")
        self.db.execute(
            "INSERT INTO irrigations(ws_id, operator_id, request_id, started_at, ended_at,"
            " duration_s, volume_l, end_reason) VALUES(?,?,?,?,?,?,?,?)",
            (
                st.ws_id,
                s["operator_id"],
                s["request_id"],
                datetime.fromtimestamp(s["started"]).isoformat(timespec="seconds"),
                datetime.fromtimestamp(ended).isoformat(timespec="seconds"),
                round(duration, 1),
                round(total, 1),
                reason,
            ),
        )
        text = REASON_TEXT.get(reason, reason)
        self.fo_event(
            s["operator_id"],
            s["request_id"],
            st.ws_id,
            "SUMMARY",
            f"Riego finalizado ({text}): {total:.1f} L en {duration:.0f} s",
            final=True,
            reason=reason,
            volume=round(total, 1),
            duration=round(duration, 1),
        )

    #### Eventos de WS (descifrado Fernet)
    def _descifrar_evento_ws(self, msg: dict) -> dict | None:
        ws_id = msg.get("ws_id")
        if not ws_id:
            return None

        # Aviso en claro enviado por WM_WS_E cuando detecta clave corrupta/incorrecta
        if str(msg.get("event", "")).upper() == "KEY_ERROR":
            self._comm_error(ws_id)
            return None

        payload_cifrado = msg.get("payload")
        clave_b64 = self._get_active_key(ws_id)
        if not payload_cifrado or not clave_b64:
            self.log(f"[SEGURIDAD] Mensaje de {ws_id} rechazado (sin cifrar o clave revocada).")
            return None

        try:
            cipher = Fernet(clave_b64.encode("utf-8"))
            datos_planos = cipher.decrypt(payload_cifrado.encode("utf-8"))
            evento = json.loads(datos_planos.decode("utf-8"))
            if evento.get("ws_id") != ws_id:
                return None
            self._comm_ok(ws_id)
            return evento
        except (InvalidToken, ValueError, UnicodeDecodeError, AttributeError):
            self._comm_error(ws_id)
            return None

    def on_ws_event(self, raw_msg):
        msg = self._descifrar_evento_ws(raw_msg)
        if msg is None:
            return

        ws_id = msg.get("ws_id")
        event = str(msg.get("event", "")).upper()
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None:
                return
            if event == "STARTED":
                self._on_started(st, msg)
            elif event == "DENIED":
                p = st.pending
                if p and p["request_id"] == msg.get("request_id"):
                    p["timer"].cancel()
                    st.pending = None
                    self.deny(
                        p["operator_id"],
                        p["request_id"],
                        ws_id,
                        msg.get("message") or "la WS ha rechazado el riego",
                    )
            elif event == "FLOW":
                self._on_flow(st, msg)
            elif event == "FINISHED":
                if st.session:
                    self._close_session(st, str(msg.get("reason", "TIME")).upper(), msg.get("volume"))
                    self.publish_status()
            elif event in ("BLOCKED", "ACTIVATED"):
                self.log(f"{ws_id}: la estación confirma {event}")

    def _on_started(self, st, msg):
        p = st.pending
        if p and p["request_id"] == msg.get("request_id"):
            p["timer"].cancel()
            st.pending = None
            self._open_session(st, p["request_id"], p["operator_id"], p["duration"])
            self.fo_event(
                p["operator_id"],
                p["request_id"],
                st.ws_id,
                "AUTHORIZED",
                f"Riego AUTORIZADO en {st.ws_id}: electroválvula abierta (límite {p['duration']} s)",
                duration=p["duration"],
            )
        elif str(msg.get("operator_id", "")).upper() == "MANUAL" and self.unavailable_reason(st) is None:
            self._open_session(st, str(uuid.uuid4()), "MANUAL", msg.get("duration"))
            self.log(f"{st.ws_id}: riego MANUAL iniciado en la propia estación")
        else:
            self.log(f"{st.ws_id}: STARTED no autorizado, se ordena parar")
            self.send_command(st.ws_id, "STOP", reason="NO_AUTORIZADO")
            return
        self.publish_status()

    def _on_flow(self, st, msg):
        s = st.session
        if not s:
            return
        try:
            st.flow = float(msg.get("flow", 0))
            st.volume = float(msg.get("volume", st.volume))
        except (TypeError, ValueError):
            return
        elapsed = int(time.time() - s["started"])
        self.fo_event(
            s["operator_id"],
            s["request_id"],
            st.ws_id,
            "PROGRESS",
            f"{st.flow:.1f} L/min - {st.volume:.1f} L acumulados",
            log=False,
            flow=st.flow,
            volume=st.volume,
            elapsed=elapsed,
        )

    #### Ordenes Central
    def block(self, ws_id):
        with self.lock:
            st = self.stations[ws_id]
            st.blocked = True
            self.audit(ws_id, self._ip(st.conn), "BLOQUEO", "Orden de CENTRAL")
            self.db.execute("UPDATE watering_stations SET blocked = 1 WHERE id = ?", (ws_id,))
            self._abort_pending(st, "la WS ha sido puesta fuera de servicio")
            self._close_session(st, "BLOQUEO")
            self.send_command(ws_id, "BLOCK")
            self.log(f"{ws_id}: puesta FUERA DE SERVICIO por CENTRAL")
            self.publish_status()

    def activate(self, ws_id):
        with self.lock:
            st = self.stations[ws_id]
            st.blocked = False
            self.audit(ws_id, self._ip(st.conn), "ACTIVACION", "Orden de CENTRAL")
            self.db.execute("UPDATE watering_stations SET blocked = 0 WHERE id = ?", (ws_id,))
            if ws_id not in self.weather_alerts:
                self.send_command(ws_id, "ACTIVATE")
            self.log(f"{ws_id}: ACTIVADA por CENTRAL ({st.status})")
            self.publish_status()

    def admin_command(self, action, ws_id, duration=None):
        action = str(action).upper()
        if action not in ("START", "BLOCK", "ACTIVATE"):
            return False, "Acción no válida"
        with self.lock:
            if ws_id == "ALL":
                targets = sorted(self.stations)
            elif ws_id in self.stations:
                targets = [ws_id]
            else:
                return False, f"WS {ws_id} desconocida"
            if not targets:
                return False, "No hay WS registradas"
            self.log(f"CENTRAL: orden {action} sobre {ws_id}")
            for t in targets:
                if action == "START":
                    self.start_irrigation(str(uuid.uuid4()), "CENTRAL", t, duration)
                elif action == "BLOCK":
                    self.block(t)
                else:
                    self.activate(t)
        return True, f"Orden {action} enviada a {len(targets)} WS"

    #### Entrada Kafka
    def on_kafka(self, topic, msg):
        try:
            if topic == TOPIC_FO_REQUESTS:
                self._on_fo_request(msg)
            elif topic == TOPIC_WS_EVENTS:
                self.on_ws_event(msg)
        except Exception as e:
            self.log(f"Error procesando mensaje de {topic}: {e!r}")

    def _on_fo_request(self, msg):
        operator_id = str(msg.get("operator_id", ""))
        request_id = str(msg.get("request_id") or uuid.uuid4())
        ws_id = msg.get("ws_id")
        self.operator_ips[operator_id] = str(msg.get("ip") or "-")[:45]
        self.audit(operator_id or "?", self.operator_ips[operator_id], "SOLICITUD_RIEGO", f"WS={ws_id}")
        if str(msg.get("action", "")).upper() != "START" or not operator_id or not ws_id:
            self.fo_event(
                operator_id or "?",
                request_id,
                ws_id,
                "DENIED",
                "Petición mal formada (action, operator_id y ws_id obligatorios)",
                final=True,
            )
            return
        self.start_irrigation(request_id, operator_id, ws_id, msg.get("duration"))

    #### Servidor sockets (con soporte opcional TLS/SSL)
    def start_socket_server(self, port):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("0.0.0.0", port))
        srv.listen(50)

        ssl_ctx = None
        cert_dir = os.environ.get("CERT_DIR", "certs")
        cert, key = os.path.join(cert_dir, "cert.pem"), os.path.join(cert_dir, "key.pem")
        if os.environ.get("SOCKET_SSL", "0") == "1":
            ensure_certificate(cert, key)
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_ctx.load_cert_chain(cert, key)

        threading.Thread(target=self._accept_loop, args=(srv, ssl_ctx), daemon=True).start()
        return srv.getsockname()[1]

    def _accept_loop(self, srv, ssl_ctx=None):
        while True:
            try:
                sock, addr = srv.accept()
            except OSError:
                break
            threading.Thread(target=self._serve_monitor, args=(sock, addr, ssl_ctx), daemon=True).start()

    def _serve_monitor(self, sock, addr, ssl_ctx=None):
        sock.settimeout(IDLE_TIMEOUT)
        if ssl_ctx is not None:
            try:
                sock = ssl_ctx.wrap_socket(sock, server_side=True)
            except (OSError, ssl.SSLError):
                sock.close()
                return
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        mc = MonitorConnection(sock)
        try:
            if mc.read_byte() != ENQ:
                sock.sendall(bytes([NACK]))
                return
            sock.sendall(bytes([ACK]))
            while True:
                b = mc.read_byte()
                if b == EOT:
                    break
                if b != STX:
                    continue
                data, received_lrc = mc.read_frame_body()
                if lrc(data) != received_lrc:
                    sock.sendall(bytes([NACK]))
                    continue
                sock.sendall(bytes([ACK]))
                answer, keep = self.handle_monitor_message(data.decode("utf-8", errors="replace"), mc)
                self._send_answer(mc, answer)
                if not keep:
                    break
        except (ConnectionError, EOFError, OSError):
            pass
        except Exception as e:
            self.log(f"Error en sesión con {addr}: {e!r}")
        finally:
            if mc.ws_id:
                self.ws_disconnected(mc.ws_id, mc)
            mc.close()

    @staticmethod
    def _send_answer(mc, text):
        frame = build_frame(text)
        for _ in range(3):
            mc.sock.sendall(frame)
            b = mc.read_byte()
            if b == EOT:
                raise EOFError
            if b != NACK:
                return

    def handle_api(self, token, body):
        esperado = os.environ.get("INTERNAL_TOKEN", "")
        if not esperado or not hmac.compare_digest(token.encode(), esperado.encode()):
            self.audit("API", "-", "ACCESO_DENEGADO", "token interno inválido")
            return json.dumps({"ok": False, "error": "token interno inválido"})
        try:
            r = json.loads(body)
            op, ip = r["op"], r.get("ip", "-")
            if op == "STATE":
                with self.lock:
                    weather = dict(self.weather)
                res = {**self.panel_state(), "operators": self.operadores(),
                   "weather": weather, "events": self.auditoria.ultimos()}
            elif op == "EVENTS":
                res = self.auditoria.ultimos()
            elif op == "COMMAND":
                ok, msg = self.admin_command(r.get("action"), str(r.get("ws_id", "")), r.get("duration"))
                if ok: self.audit("admin", ip, "ORDEN_PANEL", f"{r.get('action')} {r.get('ws_id')}")
                res = {"ok": ok, "message": msg}
            elif op == "ADD_OPERATOR":
                ok, msg = self.add_operator(r.get("operator_id", ""))
                if ok: self.audit("admin", ip, "ALTA_OPERARIO", str(r.get("operator_id")))
                res = {"ok": ok, "message": msg}
            elif op == "REVOKE_KEY":
                ok = self.revocar_clave(str(r.get("ws_id", "")))
                if ok: self.audit("admin", ip, "REVOCAR_CLAVE", f"WS={r.get('ws_id')}")
                res = {"ok": ok}
            elif op == "WEATHER":
                ws_id, alert = str(r["ws_id"]), bool(r["alert"])
                with self.lock:
                    antes = self.weather.get(ws_id, {}).get("alert", False)
                if not self.alerta_climatica(ws_id, alert, r.get("reason", "")):
                    res = {"ok": False, "error": "WS no encontrada", "code": 404}
                else:
                    with self.lock:
                        self.weather[ws_id] = {"city": r.get("city", ""), "temp": r.get("temp_c"),
                            "alert": alert, "reason": r.get("reason", ""), "weather": r.get("weather", "")}
                        self.db.execute("INSERT OR REPLACE INTO weather_state VALUES (?, ?)",
                                        (ws_id, json.dumps(self.weather[ws_id])))
                    self.set_weather_error("", ip)
                    if antes != alert:
                        self.audit("WM_W", ip, "ALERTA_CLIMA" if alert else "FIN_ALERTA_CLIMA",
                               f"WS={ws_id} ciudad={r.get('city')} temp={r.get('temp_c')} {r.get('reason','')}")
                    res = {"ok": True}
            elif op == "WEATHER_ERROR":
                detalle = str(r.get("message", ""))[:200]
                self.set_weather_error(
                    "Imposible acceder al clima. Conexión con OpenWeather no disponible."
                    + (f" ({detalle})" if detalle else "") if r.get("active") else "", ip)
                res = {"ok": True}
            elif op == "AUDIT":
                self.audit(r.get("who", "API"), ip, r.get("action", ""), r.get("detail", ""))
                res = {"ok": True}
            else:
                res = {"ok": False, "error": "operación desconocida"}
        except Exception as e:
            res = {"ok": False, "error": f"petición incorrecta: {e}"}
        return json.dumps(res, ensure_ascii=True)   # ascii: ningún byte de control en la trama


def main():
    env = os.environ.get
    p = argparse.ArgumentParser(prog=APP_NAME, description="Sistema central de WaterManagement")
    p.add_argument("socket_port", nargs="?", type=int, default=int(env("SOCKET_PORT", 5000)))
    p.add_argument("broker", nargs="?", default=env("KAFKA_BOOTSTRAP"))
    p.add_argument("--db", default=env("DB_PATH", "/app/data/wm_central.db"))
    p.add_argument("--operators", default=env("OPERATORS", ""))
    args = p.parse_args()
    if not args.broker:
        p.error("falta el broker de Kafka (IP:puerto o variable KAFKA_BOOTSTRAP)")

    db = DataBase(args.db)
    boot_log = lambda m: print(f"[{datetime.now().strftime('%H:%M:%S')}] {m}", flush=True)

    bus = None
    while bus is None:
        try:
            bus = KafkaBus(args.broker, boot_log)
        except Exception as e:
            boot_log(f"Esperando a Kafka en {args.broker} ({e})")
            time.sleep(3)
    bus.ensure_topics()

    central = Central(db, bus)
    bus.log = central.log
    central.add_operators(args.operators.split(","))

    threading.Thread(target=bus.consume_forever, args=(central.on_kafka,), daemon=True).start()

    def status_loop():
        while True:
            central.publish_status()
            time.sleep(STATUS_PERIOD)

    threading.Thread(target=status_loop, daemon=True).start()

    def registry_loop():
        while True:
            central.refresh_registry()
            time.sleep(REGISTRY_PERIOD)

    threading.Thread(target=registry_loop, daemon=True).start()

    sock_port = central.start_socket_server(args.socket_port)
    central.log(f"Sockets en :{sock_port} | Kafka en {args.broker}")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        central.log("CENTRAL detenida")


if __name__ == "__main__":
    main()