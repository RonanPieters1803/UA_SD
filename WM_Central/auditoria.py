import sqlite3
import threading
from datetime import datetime, timezone

class Auditoria:
    """Registro estructurado: fecha, quién, desde dónde, acción y detalle."""

    def __init__(self, ruta_bd):
        self.ruta_bd = ruta_bd
        self.cerrojo = threading.Lock()
        self._sql(
            "CREATE TABLE IF NOT EXISTS auditoria "
            "(id INTEGER PRIMARY KEY, fecha TEXT, quien TEXT, ip TEXT, accion TEXT, detalle TEXT)"
        )

    def _sql(self, consulta, parametros=()):
        with self.cerrojo:
            conexion = sqlite3.connect(self.ruta_bd, timeout=10)
            try:
                with conexion:
                    return conexion.execute(consulta, parametros).fetchall()
            finally:
                conexion.close()

    def registrar(self, quien, ip, accion, detalle=""):
        fecha = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self._sql(
            "INSERT INTO auditoria (fecha, quien, ip, accion, detalle) VALUES (?,?,?,?,?)",
            (fecha, quien, ip, accion, detalle),
        )

    def ultimos(self, limite=50):
        filas = self._sql(
            "SELECT fecha, quien, ip, accion, detalle FROM auditoria ORDER BY id DESC LIMIT ?",
            (limite,),
        )
        return [dict(zip(("fecha", "quien", "ip", "accion", "detalle"), f)) for f in filas]
