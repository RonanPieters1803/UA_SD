import argparse
import datetime
import hmac
import ipaddress
import json
import os
import secrets
import sqlite3
import ssl
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

APP_NAME = "WM_Registry"
DEFAULT_TOKEN_TTL_SECONDS = 3600  # 1 hora (configurable por env TOKEN_TTL_SECONDS)


def asegurar_certificado_ssl(cert_path: str, key_path: str) -> None:
    """Genera un certificado SSL autofirmado si no existen los ficheros PEM."""
    if os.path.exists(cert_path) and os.path.exists(key_path):
        return

    for path in (cert_path, key_path):
        folder = os.path.dirname(path)
        if folder:
            os.makedirs(folder, exist_ok=True)

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = issuer = x509.Name([
        x509.NameAttribute(NameOID.COUNTRY_NAME, "ES"),
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, "WaterManagement SD_UA"),
        x509.NameAttribute(NameOID.COMMON_NAME, "wm-registry.local"),
    ])

    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + datetime.timedelta(days=365))
        .add_extension(
            x509.SubjectAlternativeName([
                x509.DNSName("localhost"),
                x509.IPAddress(ipaddress.IPv4Address("127.0.0.1")),
            ]),
            critical=False,
        )
        .sign(private_key, hashes.SHA256())
    )

    with open(key_path, "wb") as f:
        f.write(
            private_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            )
        )
    with open(cert_path, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))

    print(f"[{APP_NAME}] Certificado SSL autofirmado generado en {cert_path}", flush=True)


class RegistryDB:
    """
    Compatible 100% con el esquema de database.py de WM_Central:
    tabla watering_stations (id, location, blocked, registered_at)
    ampliada con auth_token, token_expires_at y symmetric_key.
    """

    def __init__(self, db_path: str, token_ttl: int = DEFAULT_TOKEN_TTL_SECONDS):
        folder = os.path.dirname(db_path)
        if folder:
            os.makedirs(folder, exist_ok=True)
        self.token_ttl = token_ttl
        self.lock = threading.Lock()
        self.conn = sqlite3.connect(db_path, timeout=15.0, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self.lock:
            self.conn.execute("PRAGMA journal_mode=WAL;")
            self.conn.execute("PRAGMA busy_timeout=10000;")
            self.conn.executescript("""
                CREATE TABLE IF NOT EXISTS operators (
                    id   TEXT PRIMARY KEY,
                    name TEXT
                );
                CREATE TABLE IF NOT EXISTS watering_stations (
                    id            TEXT PRIMARY KEY,
                    location      TEXT NOT NULL,
                    blocked       INTEGER NOT NULL DEFAULT 0,
                    registered_at TEXT
                );
                CREATE TABLE IF NOT EXISTS irrigations (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    ws_id       TEXT,
                    operator_id TEXT,
                    request_id  TEXT,
                    started_at  TEXT,
                    ended_at    TEXT,
                    duration_s  REAL,
                    volume_l    REAL,
                    end_reason  TEXT
                );
            """)
            cols = {row["name"] for row in self.conn.execute("PRAGMA table_info(watering_stations)")}
            if "auth_token" not in cols:
                self.conn.execute("ALTER TABLE watering_stations ADD COLUMN auth_token TEXT")
            if "token_expires_at" not in cols:
                self.conn.execute("ALTER TABLE watering_stations ADD COLUMN token_expires_at TEXT")
            if "symmetric_key" not in cols:
                self.conn.execute("ALTER TABLE watering_stations ADD COLUMN symmetric_key TEXT")
            self.conn.commit()

    def _generar_credenciales(self) -> tuple[str, str, str]:
        now = datetime.datetime.now(datetime.timezone.utc)
        expires = now + datetime.timedelta(seconds=self.token_ttl)
        token = secrets.token_urlsafe(32)
        return (
            token,
            now.isoformat(timespec="seconds"),
            expires.isoformat(timespec="seconds"),
        )

    def _token_caducado(self, expires_at_str: str | None) -> bool:
        if not expires_at_str:
            return False
        try:
            exp_dt = datetime.datetime.fromisoformat(expires_at_str)
            if exp_dt.tzinfo is None:
                exp_dt = exp_dt.replace(tzinfo=datetime.timezone.utc)
            return datetime.datetime.now(datetime.timezone.utc) >= exp_dt
        except ValueError:
            return True

    def register_ws(self, ws_id: str, location: str) -> tuple[bool, int, dict]:
        ws_id = ws_id.strip()
        location = location.strip()
        if not ws_id or not location or len(ws_id) > 64 or len(location) > 128:
            return False, 400, {"ok": False, "error": "ws_id y location son obligatorios"}

        token, now_iso, expires_iso = self._generar_credenciales()

        with self.lock:
            row = self.conn.execute(
                "SELECT id, auth_token, token_expires_at FROM watering_stations WHERE id = ?",
                (ws_id,),
            ).fetchone()

            if row is not None and row["auth_token"]:
                if not self._token_caducado(row["token_expires_at"]):
                    return False, 409, {
                        "ok": False,
                        "error": f"La estación {ws_id} ya está dada de alta con un token vigente",
                    }

            if row is None:
                self.conn.execute(
                    """
                    INSERT INTO watering_stations
                        (id, location, blocked, registered_at, auth_token, token_expires_at, symmetric_key)
                    VALUES (?, ?, 0, ?, ?, ?, NULL)
                    """,
                    (ws_id, location, now_iso, token, expires_iso),
                )
            else:
                self.conn.execute(
                    """
                    UPDATE watering_stations
                    SET location = ?, registered_at = ?, auth_token = ?, token_expires_at = ?, symmetric_key = NULL
                    WHERE id = ?
                    """,
                    (location, now_iso, token, expires_iso, ws_id),
                )
            self.conn.commit()

        return True, 201, {
            "ok": True,
            "ws_id": ws_id,
            "location": location,
            "auth_token": token,
            "registered_at": now_iso,
            "expires_at": expires_iso,
            "ttl_seconds": self.token_ttl,
        }

    def verify_ws_token(self, ws_id: str, provided_token: str) -> tuple[bool, int, dict]:
        """Valida que la estación esté dada de alta, coincida el token y no haya caducado."""
        with self.lock:
            row = self.conn.execute(
                "SELECT id, location, auth_token, token_expires_at FROM watering_stations WHERE id = ?",
                (ws_id,),
            ).fetchone()

        if row is None or not row["auth_token"]:
            return False, 404, {"ok": False, "error": f"WS {ws_id} no registrada en WM_Registry"}

        if not hmac.compare_digest(row["auth_token"], provided_token):
            return False, 401, {"ok": False, "error": "Token inválido"}

        if self._token_caducado(row["token_expires_at"]):
            return False, 401, {"ok": False, "error": "Token caducado"}

        return True, 200, {
            "ok": True,
            "ws_id": row["id"],
            "location": row["location"],
            "expires_at": row["token_expires_at"],
        }

    def update_ws(self, ws_id: str, provided_token: str, new_location: str | None = None, renew_token: bool = True) -> tuple[bool, int, dict]:
        """PUT /api/ws/<ws_id>: actualiza localización y/o renueva el token caducable."""
        with self.lock:
            row = self.conn.execute(
                "SELECT id, location, auth_token FROM watering_stations WHERE id = ?",
                (ws_id,),
            ).fetchone()

            if row is None or not row["auth_token"]:
                return False, 404, {"ok": False, "error": f"Estación {ws_id} no registrada"}

            if not hmac.compare_digest(row["auth_token"], provided_token):
                return False, 401, {"ok": False, "error": "Token inválido"}

            loc = new_location.strip() if new_location and new_location.strip() else row["location"]
            if renew_token:
                token, _, expires_iso = self._generar_credenciales()
            else:
                token = row["auth_token"]
                expires_iso = None

            self.conn.execute(
                """
                UPDATE watering_stations
                SET location = ?, auth_token = ?, token_expires_at = COALESCE(?, token_expires_at)
                WHERE id = ?
                """,
                (loc, token, expires_iso, ws_id),
            )
            self.conn.commit()

        return True, 200, {
            "ok": True,
            "ws_id": ws_id,
            "location": loc,
            "auth_token": token,
            "expires_at": expires_iso,
        }

    def unregister_ws(self, ws_id: str, provided_token: str) -> tuple[bool, int, dict]:
        """DELETE /api/ws/<ws_id>: da de baja la estación validando su token."""
        with self.lock:
            row = self.conn.execute(
                "SELECT id, auth_token FROM watering_stations WHERE id = ?",
                (ws_id,),
            ).fetchone()

            if row is None or not row["auth_token"]:
                return False, 404, {"ok": False, "error": f"La estación {ws_id} no está registrada"}

            if not hmac.compare_digest(row["auth_token"], provided_token):
                return False, 401, {"ok": False, "error": "Credencial inválida para dar de baja la WS"}

            self.conn.execute("DELETE FROM watering_stations WHERE id = ?", (ws_id,))
            self.conn.commit()

        return True, 200, {"ok": True, "message": f"Estación {ws_id} dada de baja correctamente"}

    def get_ws(self, ws_id: str) -> dict | None:
        with self.lock:
            row = self.conn.execute(
                """
                SELECT id AS ws_id, location, blocked, registered_at, token_expires_at,
                       (auth_token IS NOT NULL) AS registered,
                       (symmetric_key IS NOT NULL) AS has_symmetric_key
                FROM watering_stations WHERE id = ?
                """,
                (ws_id,),
            ).fetchone()
        return dict(row) if row else None

    def list_ws(self) -> list[dict]:
        with self.lock:
            rows = self.conn.execute(
                """
                SELECT id AS ws_id, location, blocked, registered_at, token_expires_at,
                       (auth_token IS NOT NULL) AS registered,
                       (symmetric_key IS NOT NULL) AS has_symmetric_key
                FROM watering_stations ORDER BY id
                """
            ).fetchall()
        return [dict(r) for r in rows]


class RegistryHTTPHandler(BaseHTTPRequestHandler):
    db: RegistryDB = None
    admin_key: str | None = None

    def log_message(self, fmt, *args):
        ts = datetime.datetime.now().strftime("%H:%M:%S")
        print(f"[{APP_NAME}] [{ts}] {self.address_string()} - {fmt % args}", flush=True)

    def _send_json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict | None:
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > 8192:
                return None
            raw = self.rfile.read(length)
            data = json.loads(raw.decode("utf-8"))
            return data if isinstance(data, dict) else None
        except (ValueError, UnicodeDecodeError):
            return None

    def _extract_bearer_token(self) -> str | None:
        auth = self.headers.get("Authorization", "")
        if auth.startswith("Bearer "):
            return auth[len("Bearer "):].strip()
        return None

    def do_GET(self):
        path = self.path.split("?")[0].rstrip("/")
        if path == "/api/health":
            self._send_json(200, {"ok": True, "service": APP_NAME})
        elif path == "/api/ws":
            self._send_json(200, {"ok": True, "stations": self.db.list_ws()})
        elif path.startswith("/api/ws/") and path.endswith("/verify"):
            ws_id = path[len("/api/ws/"):-len("/verify")].strip("/")
            token = self._extract_bearer_token()
            if not token:
                self._send_json(401, {"ok": False, "error": "Falta cabecera Authorization: Bearer <auth_token>"})
                return
            _, status, resp = self.db.verify_ws_token(ws_id, token)
            self._send_json(status, resp)
        elif path.startswith("/api/ws/"):
            ws_id = path[len("/api/ws/"):].strip()
            info = self.db.get_ws(ws_id)
            if info:
                self._send_json(200, {"ok": True, "station": info})
            else:
                self._send_json(404, {"ok": False, "error": f"WS {ws_id} no encontrada"})
        else:
            self._send_json(404, {"ok": False, "error": "Endpoint no encontrado"})

    def do_POST(self):
        path = self.path.split("?")[0].rstrip("/")
        if path not in ("/api/ws/register", "/api/ws"):
            self._send_json(404, {"ok": False, "error": "Endpoint no encontrado"})
            return

        body = self._read_json()
        if not body:
            self._send_json(400, {"ok": False, "error": "Cuerpo JSON inválido"})
            return

        ws_id = str(body.get("ws_id", ""))
        location = str(body.get("location", ""))
        ok, status, resp = self.db.register_ws(ws_id, location)
        if ok:
            print(f"[{APP_NAME}] ALTA WS '{ws_id}' en '{location}' (expira: {resp['expires_at']})", flush=True)
        self._send_json(status, resp)

    def do_PUT(self):
        path = self.path.split("?")[0].rstrip("/")
        if not path.startswith("/api/ws/"):
            self._send_json(404, {"ok": False, "error": "Endpoint no encontrado"})
            return

        token = self._extract_bearer_token()
        if not token:
            self._send_json(401, {"ok": False, "error": "Falta cabecera Authorization: Bearer <auth_token>"})
            return

        ws_id = path[len("/api/ws/"):].strip()
        body = self._read_json() or {}
        ok, status, resp = self.db.update_ws(
            ws_id,
            token,
            new_location=body.get("location"),
            renew_token=bool(body.get("renew_token", True)),
        )
        if ok:
            print(f"[{APP_NAME}] ACTUALIZACIÓN/RENOVACIÓN WS '{ws_id}'", flush=True)
        self._send_json(status, resp)

    def do_DELETE(self):
        path = self.path.split("?")[0].rstrip("/")
        if not path.startswith("/api/ws/"):
            self._send_json(404, {"ok": False, "error": "Endpoint no encontrado"})
            return

        token = self._extract_bearer_token()
        if not token:
            self._send_json(401, {"ok": False, "error": "Falta cabecera Authorization: Bearer <auth_token>"})
            return

        ws_id = path[len("/api/ws/"):].strip()
        ok, status, resp = self.db.unregister_ws(ws_id, token)
        if ok:
            print(f"[{APP_NAME}] BAJA WS '{ws_id}'", flush=True)
        self._send_json(status, resp)


def main():
    env = os.environ.get
    parser = argparse.ArgumentParser(prog=APP_NAME, description="Servicio REST HTTPS/HTTP de registro de WS")
    parser.add_argument("--port", type=int, default=int(env("PORT", 8443)))
    parser.add_argument("--db", default=env("DB_PATH", "/app/data/wm_central.db"))
    parser.add_argument("--cert", default=env("SSL_CERT", "/app/certs/registry.crt"))
    parser.add_argument("--key", default=env("SSL_KEY", "/app/certs/registry.key"))
    parser.add_argument("--ttl", type=int, default=int(env("TOKEN_TTL_SECONDS", DEFAULT_TOKEN_TTL_SECONDS)))
    args = parser.parse_args()

    disable_tls = env("DISABLE_TLS", "0") == "1"
    db = RegistryDB(args.db, token_ttl=args.ttl)

    handler = type("BoundRegistryHandler", (RegistryHTTPHandler,), {"db": db})
    server = ThreadingHTTPServer(("0.0.0.0", args.port), handler)

    if disable_tls:
        print(f"[{APP_NAME}] Escuchando HTTP en 0.0.0.0:{args.port} | BD: {args.db} | TTL: {args.ttl}s", flush=True)
    else:
        asegurar_certificado_ssl(args.cert, args.key)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certfile=args.cert, keyfile=args.key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        print(f"[{APP_NAME}] Escuchando HTTPS en 0.0.0.0:{args.port} | BD: {args.db} | TTL: {args.ttl}s", flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print(f"\n[{APP_NAME}] Detenido.", flush=True)


if __name__ == "__main__":
    main()