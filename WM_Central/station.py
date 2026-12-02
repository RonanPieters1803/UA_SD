#### ESTADOS DE LAS ESTACIONES
AVAILABLE = "DISPONIBLE"
WATERING = "REGANDO"
LEAK = "FUGA"
OUT_OF_SERVICE = "FUERA_DE_SERVICIO"
OFFLINE = "DESCONECTADA"

class Station:
    def __init__(self, ws_id, location, blocked=False):
        self.ws_id = ws_id
        self.location = location
        self.blocked = blocked
        self.conn = None #MonitorConnection mientras esté conectada, None si no lo está
        self.leak = None
        self.flow = 0.0
        self.volume = 0.0
        self.session = None #Sesión de riego actual, None si no hay riego
        self.pending = None

    @property
    def connected(self):
        return self.conn is not None

    @property
    def status(self):
        if not self.connected:
            return OFFLINE
        if self.leak:
            return LEAK
        if self.blocked:
            return OUT_OF_SERVICE
        if self.session:
            return WATERING
        return AVAILABLE