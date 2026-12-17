import hmac
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

from central_client import CentralClient, CentralDown


class ApiHandler(BaseHTTPRequestHandler):
    timeout = 10

    def responder(self, codigo, datos):
        cuerpo = json.dumps(datos, ensure_ascii=False).encode()
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def ip(self):
        if os.environ.get("RAILWAY_ENVIRONMENT"):
            return self.headers.get("X-Real-IP", self.client_address[0])
        return self.client_address[0]

    # ---------- comunicación con Central (TCP) ----------
    def llamar(self, op, **datos):
        return self.server.central.call(op, ip=self.ip(), **datos)

    def auditar(self, quien, accion, detalle=""):
        try:
            self.llamar("AUDIT", who=quien, action=accion, detail=detalle)
        except CentralDown:
            pass  # la auditoría no debe tumbar la petición

    # ---------- utilidades HTTP ----------
    def autorizado(self, variable, quien, obligatorio=True):
        token = os.environ.get(variable, "")

        # No permitir acceso si el token no está configurado
        if not token:
            self.responder(500, {
                "error": f"El token {variable} no está configurado"
            })
            return False

        recibido = self.headers.get("X-Token", "").encode()

        # Comprobar exclusivamente el token correspondiente
        if hmac.compare_digest(recibido, token.encode()):
            return True

        self.auditar(
            quien,
            "ACCESO_DENEGADO",
            f"{self.command} {self.path}"
        )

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
        except CentralDown as error:
            print(f"[API_Central] Central no disponible: {error}", flush=True)
            self.responder(503, {"error": f"WM_Central no disponible ({error})"})
        except (ValueError, KeyError) as error:
            self.responder(400, {"error": f"Petición incorrecta: {error}"})
        except Exception as error:
            self.auditar("API", "ERROR", repr(error))
            self.responder(500, {"error": "Error interno de WM_API_Central"})

    def do_GET(self):
        self.atender(self.get)

    def do_PUT(self):
        self.atender(self.put)

    def do_DELETE(self):
        self.atender(self.delete)

    def do_POST(self):
        self.atender(self.post)

    # ---------- consultas (Front y WM_W) ----------
    def get(self, ruta):
        if not ruta:
            return self.responder(200, {"service": "WM_API_Central", "status": "ok"})
        if not self.autorizado("API_TOKEN", "lector", obligatorio=False):
            return

        if ruta == ["api", "state"]:
            self.responder(200, self.llamar("STATE"))
        elif ruta == ["api", "events"]:
            self.responder(200, self.llamar("EVENTS"))
        elif ruta[:1] == ["api"] and ruta[1:2] in (["stations"], ["operators"], ["irrigations"], ["weather"]):
            estado = self.llamar("STATE")
            if ruta == ["api", "stations"]:
                self.responder(200, estado["stations"])
            elif len(ruta) == 3 and ruta[1] == "stations":
                ws = next((s for s in estado["stations"] if str(s["ws_id"]) == ruta[2]), None)
                self.responder(200 if ws else 404, ws or {"error": "WS no encontrada"})
            elif ruta == ["api", "operators"]:
                self.responder(200, estado["operators"])
            elif ruta == ["api", "irrigations"]:
                self.responder(200, [s for s in estado["stations"] if s["status"] == "REGANDO"])
            elif ruta == ["api", "weather"]:
                self.responder(200, estado["weather"])
            else:
                self.responder(404, {"error": "Ruta no encontrada"})
        else:
            self.responder(404, {"error": "Ruta no encontrada"})

    # ---------- botones del panel y alertas ----------
    def post(self, ruta):
        # WM_W: POST /api/weather/alert  {"ws_id","city","alert","reason","temp_c","weather"}
        if ruta == ["api", "weather", "alert"]:
            if not self.autorizado("WEATHER_TOKEN", "WM_W"):
                return
            d = self.leer_json()
            if not isinstance(d["alert"], bool):
                raise ValueError("alert debe ser true o false")
            temp = d.get("temp_c")
            self.guardar_clima(
                str(d["ws_id"]),
                str(d.get("city", "")),
                None if temp is None else float(temp),
                d["alert"],
                str(d.get("reason", ""))[:200],
                str(d.get("weather", ""))[:50],
            )
            return

        # WM_W: POST /api/weather/error  {"active": true|false, "message": "..."}
        if ruta == ["api", "weather", "error"]:
            if not self.autorizado("WEATHER_TOKEN", "WM_W"):
                return
            d = self.leer_json()
            if not isinstance(d["active"], bool):
                raise ValueError("active debe ser true o false")
            self.llamar("WEATHER_ERROR", active=d["active"], message=str(d.get("message", "")))
            return self.responder(200, {"ok": True})

        # Alias POST /api/ws/<ws_id>/revoke
        if len(ruta) == 4 and ruta[:2] == ["api", "ws"] and ruta[3] == "revoke":
            if not self.autorizado("ADMIN_TOKEN", "admin"):
                return
            self.revocar(ruta[2])
            return

        if ruta not in (["api", "command"], ["api", "operators"]):
            return self.responder(404, {"error": "Ruta no encontrada"})
        if not self.autorizado("ADMIN_TOKEN", "admin"):
            return
        datos = self.leer_json()
        if ruta[1] == "operators":
            res = self.llamar("ADD_OPERATOR", operator_id=datos.get("operator_id", ""))
        else:
            res = self.llamar(
                "COMMAND",
                action=datos.get("action"),
                ws_id=str(datos.get("ws_id", "")),
                duration=datos.get("duration"),
            )
        self.responder(200 if res.get("ok") else 400, {"ok": res.get("ok", False), "message": res.get("message", res.get("error", ""))})

    # ---------- modificaciones ----------
    def put(self, ruta):
        if len(ruta) == 3 and ruta[:2] == ["api", "weather"]:
            if not self.autorizado("WEATHER_TOKEN", "WM_W"):
                return
            datos = self.leer_json()
            if not isinstance(datos["alert"], bool):
                raise ValueError("alert debe ser true o false")
            self.guardar_clima(ruta[2], str(datos["city"]), float(datos["temp"]), datos["alert"])

        elif len(ruta) == 4 and ruta[:2] == ["api", "stations"] and ruta[3] == "status":
            if not self.autorizado("ADMIN_TOKEN", "admin"):
                return
            accion = self.leer_json()["action"]
            if accion not in ("block", "activate"):
                raise ValueError("action debe ser block o activate")
            res = self.llamar("COMMAND", action=accion.upper(), ws_id=ruta[2])
            self.responder(200 if res.get("ok") else 404,
                           {"ok": True} if res.get("ok") else {"error": "WS no encontrada"})
        else:
            self.responder(404, {"error": "Ruta no encontrada"})

    def delete(self, ruta):
        if len(ruta) == 3 and ruta[:2] == ["api", "alerts"]:
            if not self.autorizado("WEATHER_TOKEN", "WM_W"):
                return
            anterior = self.llamar("STATE").get("weather", {}).get(ruta[2], {})
            self.guardar_clima(
                ruta[2],
                anterior.get("city", ""),
                anterior.get("temp"),
                False,
                "Alerta cancelada",
                anterior.get("weather", ""),
            )

        elif len(ruta) == 4 and ruta[:2] == ["api", "stations"] and ruta[3] == "key":
            if not self.autorizado("ADMIN_TOKEN", "admin"):
                return
            self.revocar(ruta[2])
        else:
            self.responder(404, {"error": "Ruta no encontrada"})

    def guardar_clima(self, ws_id, ciudad, temperatura, alerta, motivo="", clima=""):
        res = self.llamar("WEATHER", ws_id=ws_id, city=ciudad, temp_c=temperatura,
                          alert=alerta, reason=motivo, weather=clima)
        if res.get("code") == 404:
            return self.responder(404, {"error": "WS no encontrada"})
        self.responder(200 if res.get("ok") else 400, {"ok": bool(res.get("ok"))})

    def revocar(self, ws_id):
        res = self.llamar("REVOKE_KEY", ws_id=ws_id)
        if not res.get("ok"):
            return self.responder(404, {"error": "WS no encontrada"})
        self.responder(200, {"ok": True})

    def log_message(self, fmt, *args):
        print(f"[API_Central] {self.address_string()} {fmt % args}", flush=True)


def iniciar_api(puerto=8080):
    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), ApiHandler)
    servidor.central = CentralClient(
        os.environ["CENTRAL_HOST"],
        int(os.environ["CENTRAL_PORT"]),
        os.environ["INTERNAL_TOKEN"],
        tls=os.environ.get("CENTRAL_TLS") == "1",
    )
    print(f"API_Central en http://0.0.0.0:{puerto} -> Central {os.environ['CENTRAL_HOST']}:{os.environ['CENTRAL_PORT']}", flush=True)
    return servidor


if __name__ == "__main__":
    iniciar_api(int(os.environ.get("PORT", 8080))).serve_forever()