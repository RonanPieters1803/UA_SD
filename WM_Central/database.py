import datetime
import hmac
import os
import sqlite3
import threading
from cryptography.fernet import Fernet


class DataBase:
    def __init__(self, path: str):
        folder = os.path.dirname(path)
        if folder:
            os.makedirs(folder, exist_ok=True)
        self.path = path
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(path, timeout=15.0, check_same_thread=False)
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

    def query(self, sql: str, params=()):
        with self.lock:
            return self.conn.execute(sql, params).fetchall()

    def execute(self, sql: str, params=()):
        with self.lock:
            cur = self.conn.execute(sql, params)
            self.conn.commit()
            return cur

    def autenticar_ws(self, ws_id: str, token: str) -> tuple[bool, str]:
        """Valida el token emitido por WM_Registry y genera una clave simétrica Fernet nueva."""
        with self.lock:
            row = self.conn.execute(
                "SELECT location, blocked, auth_token, token_expires_at FROM watering_stations WHERE id = ?",
                (ws_id,),
            ).fetchone()

            if row is None or not row["auth_token"]:
                return False, "WS no registrada en WM_Registry"

            if not hmac.compare_digest(row["auth_token"], token):
                return False, "Token inválido"

            expires_at = row["token_expires_at"]
            if expires_at:
                try:
                    exp_dt = datetime.datetime.fromisoformat(expires_at)
                    if exp_dt.tzinfo is None:
                        exp_dt = exp_dt.replace(tzinfo=datetime.timezone.utc)
                    if datetime.datetime.now(datetime.timezone.utc) >= exp_dt:
                        return False, "Token caducado"
                except ValueError:
                    return False, "Formato de expiración inválido"

            nueva_clave = Fernet.generate_key().decode("utf-8")
            self.conn.execute(
                "UPDATE watering_stations SET symmetric_key = ? WHERE id = ?",
                (nueva_clave, ws_id),
            )
            self.conn.commit()
            return True, nueva_clave

    def obtener_clave_simetrica(self, ws_id: str) -> str | None:
        with self.lock:
            row = self.conn.execute(
                "SELECT symmetric_key FROM watering_stations WHERE id = ?",
                (ws_id,),
            ).fetchone()
            return row["symmetric_key"] if row and row["symmetric_key"] else None

    def revocar_clave_ws(self, ws_id: str) -> None:
        with self.lock:
            self.conn.execute(
                "UPDATE watering_stations SET symmetric_key = NULL WHERE id = ?",
                (ws_id,),
            )
            self.conn.commit()