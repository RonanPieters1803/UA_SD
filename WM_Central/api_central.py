"""API_Central: API REST de WM_Central (la usan el Front y WM_W).

Se ejecuta DENTRO del proceso de Central:   iniciar_api(central, "wm.db", 8080)

El objeto `central` debe tener estos métodos (deben ser seguros entre hilos):
    estado()                      -> {"stations": [...], "summary": {...}, "messages": [...]}
    operadores()                  -> lista de operarios
    alerta_climatica(ws_id, bool) -> False si la WS no existe
    cambiar_estado(ws_id, accion) -> False si la WS no existe (accion: "block" o "activate")
    revocar_clave(ws_id)          -> False si la WS no existe
"""
import hmac
import json
import os
import sqlite3
import ssl
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

from panelHandler import PANEL_HTML


class Auditoria:
    """Registro estructurado: fecha, quién, desde dónde, acción y detalle."""

    def __init__(self, ruta_bd):
        self.ruta_bd = ruta_bd
        self.cerrojo = threading.Lock()
        self._sql("CREATE TABLE IF NOT EXISTS auditoria "
                  "(id INTEGER PRIMARY KEY, fecha TEXT, quien TEXT, ip TEXT, accion TEXT, detalle TEXT)")

    def _sql(self, consulta, parametros=()):
        with self.cerrojo:
            conexion = sqlite3.connect(self.ruta_bd, timeout=5)
            try:
                with conexion:  # confirma los cambios
                    return conexion.execute(consulta, parametros).fetchall()
            finally:
                conexion.close()

    def registrar(self, quien, ip, accion, detalle=""):
        fecha = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self._sql("INSERT INTO auditoria (fecha, quien, ip, accion, detalle) VALUES (?,?,?,?,?)",
                  (fecha, quien, ip, accion, detalle))

    def ultimos(self, limite=50):
        filas = self._sql("SELECT fecha, quien, ip, accion, detalle FROM auditoria "
                          "ORDER BY id DESC LIMIT ?", (limite,))
        return [dict(zip(("fecha", "quien", "ip", "accion", "detalle"), f)) for f in filas]


class ApiHandler(BaseHTTPRequestHandler):
    timeout = 10  # corta clientes que se quedan colgados

    # ---------- utilidades ----------
    def responder(self, codigo, datos):
        cuerpo = json.dumps(datos, ensure_ascii=False).encode()
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def ip(self):
        # En Railway la IP real del cliente llega en una cabecera del proxy
        if os.environ.get("RAILWAY_ENVIRONMENT"):
            return self.headers.get("X-Real-IP", self.client_address[0])
        return self.client_address[0]

    def autorizado(self, variable, quien, obligatorio=True):
        token = os.environ.get(variable, "")
        if not token and not obligatorio:
            return True
        recibido = self.headers.get("X-Token", "").encode()
        validos = [token]
        if variable == "API_TOKEN":  # el administrador también puede consultar
            validos.append(os.environ.get("ADMIN_TOKEN", ""))
        if any(t and hmac.compare_digest(recibido, t.encode()) for t in validos):
            return True
        self.server.auditoria.registrar(quien, self.ip(), "ACCESO_DENEGADO",
                                        f"{self.command} {self.path}")
        self.responder(401, {"error": "Token no válido"})
        return False

    def leer_json(self):
        longitud = int(self.headers.get("Content-Length", 0))
        if not 0 <= longitud <= 10_000:
            raise ValueError("Cuerpo demasiado grande")
        datos = json.loads(self.rfile.read(longitud) or b"{}")
        if not isinstance(datos, dict):
            raise ValueError("Se esperaba un objeto JSON")
        return datos

    def ruta(self):
        return [unquote(p) for p in urlparse(self.path).path.split("/") if p]

    def atender(self, funcion):
        try:
            funcion(self.ruta())
        except (ValueError, KeyError) as error:
            self.responder(400, {"error": f"Petición incorrecta: {error}"})
        except Exception as error:
            self.server.auditoria.registrar("API", self.ip(), "ERROR", repr(error))
            self.responder(500, {"error": "Error interno de WM_Central"})

    def do_GET(self):
        self.atender(self.get)

    def do_PUT(self):
        self.atender(self.put)

    def do_DELETE(self):
        self.atender(self.delete)

    # ---------- consultas (Front) ----------
    def get(self, ruta):
        if not ruta:  # panel web de Central
            cuerpo = PANEL_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)
            return
        if not self.autorizado("API_TOKEN", "lector", obligatorio=False):
            return
        central, servidor = self.server.central, self.server
        with servidor.cerrojo:
            clima = dict(servidor.clima)

        if ruta == ["api", "state"]:
            self.responder(200, {**central.estado(),
                                 "operators": central.operadores(),
                                 "weather": clima,
                                 "events": servidor.auditoria.ultimos()})
        elif ruta == ["api", "stations"]:
            self.responder(200, central.estado()["stations"])
        elif len(ruta) == 3 and ruta[:2] == ["api", "stations"]:
            ws = next((s for s in central.estado()["stations"] if str(s["ws_id"]) == ruta[2]), None)
            self.responder(200 if ws else 404, ws or {"error": "WS no encontrada"})
        elif ruta == ["api", "operators"]:
            self.responder(200, central.operadores())
        elif ruta == ["api", "irrigations"]:
            self.responder(200, [s for s in central.estado()["stations"] if s["status"] == "REGANDO"])
        elif ruta == ["api", "weather"]:
            self.responder(200, clima)
        elif ruta == ["api", "events"]:
            self.responder(200, servidor.auditoria.ultimos())
        else:
            self.responder(404, {"error": "Ruta no encontrada"})

    def do_POST(self):
        self.atender(self.post)

    # ---------- botones del panel ----------
    def post(self, ruta):
        # WM_W: POST /api/weather/alert  {"ws_id","city","alert","reason","temp_c","weather"}
        if ruta == ["api", "weather", "alert"]:
            if not self.autorizado("WEATHER_TOKEN", "WM_W"):
                return
            d = self.leer_json()
            if not isinstance(d["alert"], bool):
                raise ValueError("alert debe ser true o false")
            temp = d.get("temp_c")
            self.guardar_clima(str(d["ws_id"]), str(d.get("city", "")),
                               None if temp is None else float(temp), d["alert"],
                               str(d.get("reason", ""))[:200], str(d.get("weather", ""))[:50])
            return
        if ruta not in (["api", "command"], ["api", "operators"]):
            return self.responder(404, {"error": "Ruta no encontrada"})
        if not self.autorizado("ADMIN_TOKEN", "admin"):
            return
        datos, central = self.leer_json(), self.server.central
        if ruta[1] == "operators":
            ok, mensaje = central.add_operator(datos.get("operator_id", ""))
        else:
            ok, mensaje = central.admin_command(
                datos.get("action"), str(datos.get("ws_id", "")), datos.get("duration"))
        if ok:
            self.server.auditoria.registrar("admin", self.ip(), "ORDEN_PANEL", json.dumps(datos))
        self.responder(200 if ok else 400, {"ok": ok, "message": mensaje})

    # ---------- modificaciones ----------
    def put(self, ruta):
        # WM_W: PUT /api/weather/<ws_id>   {"city": "Alicante", "temp": -2.0, "alert": true}
        if len(ruta) == 3 and ruta[:2] == ["api", "weather"]:
            if not self.autorizado("WEATHER_TOKEN", "WM_W"):
                return
            datos = self.leer_json()
            if not isinstance(datos["alert"], bool):
                raise ValueError("alert debe ser true o false")
            self.guardar_clima(ruta[2], str(datos["city"]), float(datos["temp"]), datos["alert"])

        # Administrador: PUT /api/stations/<ws_id>/status   {"action": "block"}
        elif len(ruta) == 4 and ruta[:2] == ["api", "stations"] and ruta[3] == "status":
            if not self.autorizado("ADMIN_TOKEN", "admin"):
                return
            accion = self.leer_json()["action"]
            if accion not in ("block", "activate"):
                raise ValueError("action debe ser block o activate")
            self.ejecutar("admin", accion.upper(), ruta[2],
                          self.server.central.cambiar_estado(ruta[2], accion))
        else:
            self.responder(404, {"error": "Ruta no encontrada"})

    def delete(self, ruta):
        # WM_W cancela la alerta: DELETE /api/alerts/<ws_id>
        if len(ruta) == 3 and ruta[:2] == ["api", "alerts"]:
            if not self.autorizado("WEATHER_TOKEN", "WM_W"):
                return
            with self.server.cerrojo:
                anterior = dict(self.server.clima.get(ruta[2], {}))
            self.guardar_clima(ruta[2], anterior.get("city", ""), anterior.get("temp"), False,
                               "Alerta cancelada", anterior.get("weather", ""))

        # Administrador revoca la clave: DELETE /api/stations/<ws_id>/key
        elif len(ruta) == 4 and ruta[:2] == ["api", "stations"] and ruta[3] == "key":
            if not self.autorizado("ADMIN_TOKEN", "admin"):
                return
            self.ejecutar("admin", "REVOCAR_CLAVE", ruta[2],
                          self.server.central.revocar_clave(ruta[2]))
        else:
            self.responder(404, {"error": "Ruta no encontrada"})

    def guardar_clima(self, ws_id, ciudad, temperatura, alerta, motivo="", clima=""):
        servidor = self.server
        with servidor.cerrojo:
            antes = servidor.clima.get(ws_id, {}).get("alert", False)
            # Se avisa siempre a Central: repetir el mismo aviso no debe tener efecto
            if not servidor.central.alerta_climatica(ws_id, alerta, motivo):
                return self.responder(404, {"error": "WS no encontrada"})
            servidor.clima[ws_id] = {"city": ciudad, "temp": temperatura, "alert": alerta,
                                     "reason": motivo, "weather": clima}
        if antes != alerta:  # solo se audita el cambio, no cada consulta de 4 s
            accion = "ALERTA_CLIMA" if alerta else "FIN_ALERTA_CLIMA"
            servidor.auditoria.registrar("WM_W", self.ip(), accion,
                                         f"WS={ws_id} ciudad={ciudad} temp={temperatura} {motivo}")
        self.responder(200, {"ok": True})

    def ejecutar(self, quien, accion, ws_id, correcto):
        if not correcto:
            return self.responder(404, {"error": "WS no encontrada"})
        self.server.auditoria.registrar(quien, self.ip(), accion, f"WS={ws_id}")
        self.responder(200, {"ok": True})


def iniciar_api(central, ruta_bd="wm.db", puerto=8080, cert_dir=None):
    """Arranca la API en un hilo aparte y devuelve el servidor."""
    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), ApiHandler)
    servidor.central = central
    servidor.auditoria = Auditoria(ruta_bd)
    servidor.clima = {}
    servidor.cerrojo = threading.Lock()

    # HTTPS solo si hay certificados (en Railway no hacen falta)
    cert_dir = cert_dir or os.environ.get("CERT_DIR", "certs")
    cert, clave = os.path.join(cert_dir, "cert.pem"), os.path.join(cert_dir, "key.pem")
    protocolo = "http"
    if os.path.exists(cert) and os.path.exists(clave):
        contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        contexto.load_cert_chain(cert, clave)
        servidor.socket = contexto.wrap_socket(servidor.socket, server_side=True,
                                               do_handshake_on_connect=False)
        protocolo = "https"

    threading.Thread(target=servidor.serve_forever, daemon=True).start()
    print(f"API_Central en {protocolo}://0.0.0.0:{puerto}")
    return servidor