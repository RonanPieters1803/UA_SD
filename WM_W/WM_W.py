import argparse
import json
import os
import threading
import time
import urllib3
import requests

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

APP_NAME = "WM_W"
POLL_INTERVAL = 30  # Consulta cada 4 segundos según especificación
CITY_CACHE_TTL = 60  # Evita HTTP 429 respetando el límite gratuito de OpenWeather (60 req/min)
OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
RAIN_CONDITIONS = {"Rain", "Drizzle", "Thunderstorm", "Snow"}


class WeatherControlOffice:
    def __init__(
        self,
        api_central_url: str,
        openweather_key: str,
        cities_file: str | None = None,
        api_token: str | None = None,
        weather_token: str | None = None,
    ):
        self.api_central_url = api_central_url.rstrip("/")
        self.openweather_key = openweather_key.strip()
        self.cities_file = cities_file
        self.api_token = (api_token or "").strip()
        # Si no se pasa WEATHER_TOKEN aparte, reutiliza api_token por comodidad
        self.weather_token = (weather_token or api_token or "").strip()

        self.lock = threading.Lock()
        self.running = threading.Event()
        self.running.set()

        self.manual_ws_city: dict[str, str] = {}
        self.location_city: dict[str, str] = {}
        self.stations_from_central: list[dict] = []

        self.last_status: dict[str, dict] = {}
        self.last_weather_cache: dict[str, dict] = {}

        if self.cities_file:
            self.cargar_fichero_ciudades(self.cities_file, silent=True)

    def _headers_lectura(self) -> dict:
        headers = {"Content-Type": "application/json"}
        if self.api_token:
            headers["X-Token"] = self.api_token
        return headers

    def _headers_clima(self) -> dict:
        headers = {"Content-Type": "application/json"}
        if self.weather_token:
            headers["X-Token"] = self.weather_token
        return headers

    # --- GESTIÓN DE CONFIGURACIÓN Y CIUDADES EN TIEMPO REAL ---
    def cargar_fichero_ciudades(self, path: str, silent: bool = False) -> None:
        if not os.path.exists(path):
            if not silent:
                print(f"[{APP_NAME}] Fichero '{path}' no encontrado.", flush=True)
            return
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                if isinstance(data.get("ws_cities"), dict):
                    self.manual_ws_city.update({str(k): str(v) for k, v in data["ws_cities"].items()})
                elif isinstance(data, dict):
                    for k, v in data.items():
                        if isinstance(v, str):
                            self.manual_ws_city[str(k)] = v
                            self.location_city[str(k)] = v
                if isinstance(data.get("location_cities"), dict):
                    self.location_city.update({str(k): str(v) for k, v in data["location_cities"].items()})
            print(f"[{APP_NAME}] Configuración de ciudades cargada desde '{path}'.", flush=True)
        except Exception as e:
            print(f"[{APP_NAME}] Error leyendo fichero de ciudades '{path}': {e}", flush=True)

    def guardar_fichero_ciudades(self) -> None:
        if not self.cities_file:
            return
        try:
            with self.lock:
                payload = {
                    "ws_cities": dict(self.manual_ws_city),
                    "location_cities": dict(self.location_city),
                }
            with open(self.cities_file, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, ensure_ascii=False)
        except Exception as e:
            print(f"[{APP_NAME}] No se pudo guardar '{self.cities_file}': {e}", flush=True)

    def set_ws_city(self, ws_id: str, city: str) -> None:
        ws_id = ws_id.strip()
        city = city.strip()
        if not ws_id or not city:
            return
        with self.lock:
            self.manual_ws_city[ws_id] = city
            self.last_status.pop(ws_id, None)
        self.guardar_fichero_ciudades()
        print(f"[{APP_NAME}] Ciudad actualizada en caliente: {ws_id} -> '{city}'", flush=True)

    def set_all_cities(self, city: str) -> None:
        city = city.strip()
        if not city:
            return
        with self.lock:
            targets = set(self.manual_ws_city.keys()) | {s["ws_id"] for s in self.stations_from_central if "ws_id" in s}
            for ws_id in targets:
                self.manual_ws_city[ws_id] = city
                self.last_status.pop(ws_id, None)
        self.guardar_fichero_ciudades()
        print(f"[{APP_NAME}] Todas las WS asignadas a la ciudad '{city}'.", flush=True)

    def _resolver_objetivos(self) -> dict[str, str]:
        with self.lock:
            objetivos: dict[str, str] = {}
            for st in self.stations_from_central:
                ws_id = st.get("ws_id")
                loc = st.get("location", "")
                if not ws_id:
                    continue
                if ws_id in self.manual_ws_city:
                    objetivos[ws_id] = self.manual_ws_city[ws_id]
                elif loc in self.location_city:
                    objetivos[ws_id] = self.location_city[loc]
                elif loc:
                    objetivos[ws_id] = loc
            for ws_id, city in self.manual_ws_city.items():
                objetivos[ws_id] = city
            return objetivos

    # --- COMUNICACIÓN CON API_CENTRAL ---
    def sincronizar_estaciones_central(self) -> None:
        try:
            resp = requests.get(
                f"{self.api_central_url}/api/state",
                headers=self._headers_lectura(),
                verify=False,
                timeout=4,
            )
            if resp.status_code == 200:
                data = resp.json()
                stations = data.get("stations", [])
                if isinstance(stations, list):
                    with self.lock:
                        self.stations_from_central = stations
            elif resp.status_code == 401:
                print(f"[{APP_NAME}] Token no válido leyendo /api/state (revisa API_TOKEN).", flush=True)
            else:
                print(f"[{APP_NAME}] Error consultando API_Central ({resp.status_code}).", flush=True)
        except Exception:
            print(f"[{APP_NAME}] Imposible conectar con API_Central ({self.api_central_url}).", flush=True)

    def notificar_alerta_central(
        self,
        ws_id: str,
        city: str,
        active: bool,
        reason: str,
        temp_c: float | None,
        weather_main: str,
    ) -> bool:
        payload = {
            "ws_id": ws_id,
            "city": city,
            "alert": active,
            "reason": reason,
            "temp_c": temp_c,
            "weather": weather_main,
        }
        try:
            resp = requests.post(
                f"{self.api_central_url}/api/weather/alert",
                json=payload,
                headers=self._headers_clima(),
                verify=False,
                timeout=4,
            )
            if resp.status_code in (200, 201, 204):
                estado_txt = f"ALERTA ACTIVADA ({reason})" if active else "ALERTA CANCELADA (clima favorable)"
                print(f"[{APP_NAME}] -> API_Central [{ws_id} | {city}]: {estado_txt}", flush=True)
                return True
            elif resp.status_code == 401:
                print(f"[{APP_NAME}] API_Central rechazó WEATHER_TOKEN (401). Configúralo en opción 5.", flush=True)
                return False
            elif resp.status_code == 404:
                print(f"[{APP_NAME}] WS '{ws_id}' aún no registrada en WM_Central (404).", flush=True)
                return False
            else:
                print(f"[{APP_NAME}] API_Central rechazó notificación ({resp.status_code}): {resp.text}", flush=True)
                return False
        except Exception:
            print(f"[{APP_NAME}] Imposible enviar estado climático a API_Central.", flush=True)
            return False

    # --- CONSULTA A OPENWEATHER ---
    # --- CONSULTA A OPENWEATHER ---
    def consultar_openweather(self, city: str) -> tuple[bool, float, str, str] | None:
        if not self.openweather_key:
            print(f"[{APP_NAME}] Falta OPENWEATHER_API_KEY. Configúrala en el menú (opción 4).", flush=True)
            return None

        ahora = time.monotonic()
        with self.lock:
            cached = self.last_weather_cache.get(city)
            if cached and (ahora - cached.get("fetched_at", 0.0)) < CITY_CACHE_TTL:
                return cached["alert"], cached["temp_c"], cached["weather"], cached["reason"]

        try:
            resp = requests.get(
                OPENWEATHER_URL,
                params={"q": city, "appid": self.openweather_key, "units": "metric", "lang": "es"},
                timeout=4,
            )
            if resp.status_code == 401:
                print(f"[{APP_NAME}] API_KEY de OpenWeather inválida (401 Unauthorized).", flush=True)
                return None
            if resp.status_code == 404:
                print(f"[{APP_NAME}] Ciudad '{city}' no encontrada en OpenWeather (404).", flush=True)
                return None
            if resp.status_code == 429:
                print(f"[{APP_NAME}] Límite de OpenWeather (429) para '{city}'. Esperando enfriamiento...", flush=True)
                if cached:
                    cached["fetched_at"] = ahora
                    return cached["alert"], cached["temp_c"], cached["weather"], cached["reason"]
                return None
            if resp.status_code != 200:
                print(f"[{APP_NAME}] OpenWeather devolvió HTTP {resp.status_code} para '{city}'.", flush=True)
                return None

            data = resp.json()
            temp_c = float(data["main"]["temp"])
            if temp_c > 150:
                temp_c = round(temp_c - 273.15, 2)

            weather_list = data.get("weather") or []
            weather_main = weather_list[0].get("main", "Clear") if weather_list else "Clear"
            weather_desc = weather_list[0].get("description", "") if weather_list else ""

            llueve = (weather_main in RAIN_CONDITIONS) or ("rain" in data) or ("snow" in data)
            helada = temp_c < 0.0

            motivos = []
            if helada:
                motivos.append(f"Temperatura bajo cero ({temp_c:.1f}°C)")
            if llueve:
                motivos.append(f"Precipitaciones ({weather_main}: {weather_desc})")

            hay_alerta = helada or llueve
            motivo_str = " y ".join(motivos) if motivos else f"Clima favorable ({temp_c:.1f}°C, {weather_main})"

            with self.lock:
                self.last_weather_cache[city] = {
                    "temp_c": temp_c,
                    "weather": weather_main,
                    "description": weather_desc,
                    "alert": hay_alerta,
                    "reason": motivo_str,
                    "updated_at": time.strftime("%H:%M:%S"),
                    "fetched_at": ahora,
                }

            return hay_alerta, temp_c, weather_main, motivo_str

        except (requests.RequestException, KeyError, ValueError):
            print(f"[{APP_NAME}] Imposible acceder al clima. Conexión con OpenWeather no disponible ({city}).", flush=True)
            return None
        
    # --- BUCLE PRINCIPAL CADA 4 SEGUNDOS ---
    def loop_meteorologico(self) -> None:
        while self.running.is_set():
            inicio_ciclo = time.monotonic()

            self.sincronizar_estaciones_central()
            objetivos = self._resolver_objetivos()

            resultados_por_ciudad: dict[str, tuple[bool, float, str, str] | None] = {}
            for city in set(objetivos.values()):
                resultados_por_ciudad[city] = self.consultar_openweather(city)

            for ws_id, city in sorted(objetivos.items()):
                res = resultados_por_ciudad.get(city)
                if res is None:
                    continue

                hay_alerta, temp_c, weather_main, motivo = res
                with self.lock:
                    previo = self.last_status.get(ws_id)

                if previo is None or previo["alert"] != hay_alerta or previo["city"] != city:
                    ok = self.notificar_alerta_central(ws_id, city, hay_alerta, motivo, temp_c, weather_main)
                    if ok:
                        with self.lock:
                            self.last_status[ws_id] = {
                                "alert": hay_alerta,
                                "city": city,
                                "reason": motivo,
                                "temp": temp_c,
                                "weather": weather_main,
                            }

            transcurrido = time.monotonic() - inicio_ciclo
            espera = max(0.1, POLL_INTERVAL - transcurrido)
            if not self.running.is_set():
                break
            time.sleep(espera)

    # --- MENÚ INTERACTIVO ---
    def menu_interactivo(self) -> None:
        while self.running.is_set():
            print(f"\n--- MENÚ WEATHER CONTROL OFFICE ({APP_NAME}) ---")
            print("1. Cambiar ciudad de una WS en tiempo real")
            print("2. Cambiar ciudad de TODAS las WS")
            print("3. Ver estado meteorológico y alertas actuales")
            print("4. Cambiar API_KEY de OpenWeather en tiempo real")
            print("5. Cambiar WEATHER_TOKEN de API_Central en tiempo real")
            print("6. Recargar fichero de ciudades")
            print("7. Salir")
            try:
                opcion = input("WM_W> ").strip()
            except (EOFError, KeyboardInterrupt):
                self.running.clear()
                return

            if opcion == "1":
                ws_id = input("  ID de la WS (ej. WS-01): ").strip()
                city = input("  Nueva ciudad OpenWeather (ej. Oslo, London, Alicante): ").strip()
                self.set_ws_city(ws_id, city)
            elif opcion == "2":
                city = input("  Ciudad OpenWeather para todas las WS: ").strip()
                self.set_all_cities(city)
            elif opcion == "3":
                objetivos = self._resolver_objetivos()
                with self.lock:
                    estados = dict(self.last_status)
                    cache = dict(self.last_weather_cache)
                if not objetivos:
                    print("  (No hay estaciones detectadas todavía)")
                for ws_id, city in sorted(objetivos.items()):
                    st = estados.get(ws_id)
                    c = cache.get(city)
                    if st:
                        flag = "ALERTA (Parada)" if st["alert"] else "OK (Favorable)"
                        print(f"  {ws_id:<10} | Ciudad: {city:<15} | {flag:<18} | {st['reason']}")
                    elif c:
                        print(f"  {ws_id:<10} | Ciudad: {city:<15} | Pendiente sync   | {c['reason']}")
                    else:
                        print(f"  {ws_id:<10} | Ciudad: {city:<15} | Sin datos de OpenWeather")
            elif opcion == "4":
                nueva_key = input("  Nueva OPENWEATHER_API_KEY: ").strip()
                if nueva_key:
                    self.openweather_key = nueva_key
                    print(f"[{APP_NAME}] OPENWEATHER_API_KEY actualizada en caliente.", flush=True)
            elif opcion == "5":
                nuevo_tok = input("  Nuevo WEATHER_TOKEN: ").strip()
                if nuevo_tok:
                    self.weather_token = nuevo_tok
                    print(f"[{APP_NAME}] WEATHER_TOKEN actualizado en caliente.", flush=True)
            elif opcion == "6":
                ruta = self.cities_file or input("  Ruta del fichero JSON: ").strip()
                if ruta:
                    self.cities_file = ruta
                    self.cargar_fichero_ciudades(ruta)
            elif opcion == "7":
                self.running.clear()
                return


def main():
    env = os.environ.get
    parser = argparse.ArgumentParser(prog=APP_NAME, description="Oficina Meteorológica WaterManagement")
    parser.add_argument("api_central", nargs="?", default=env("API_CENTRAL_URL", "http://localhost:8080"),
                        help="URL base de API_Central (ej. https://tu-central.up.railway.app)")
    parser.add_argument("api_key", nargs="?", default=env("OPENWEATHER_API_KEY", ""),
                        help="API Key gratuita de OpenWeather")
    parser.add_argument("--cities-file", default=env("CITIES_FILE", "ciudades_ws.json"),
                        help="Fichero JSON opcional con mapeo WS -> Ciudad")
    parser.add_argument("--api-token", default=env("API_TOKEN", env("PANEL_TOKEN", "")),
                        help="Token de lectura para GET /api/state")
    parser.add_argument("--weather-token", default=env("WEATHER_TOKEN", ""),
                        help="Token de escritura para POST /api/weather/alert")
    args = parser.parse_args()

    wmo = WeatherControlOffice(
        api_central_url=args.api_central,
        openweather_key=args.api_key,
        cities_file=args.cities_file,
        api_token=args.api_token,
        weather_token=args.weather_token,
    )

    print(f"[{APP_NAME}] Iniciado | API_Central: {wmo.api_central_url} | Polling cada {POLL_INTERVAL}s", flush=True)
    threading.Thread(target=wmo.loop_meteorologico, daemon=True).start()
    wmo.menu_interactivo()


if __name__ == "__main__":
    main()