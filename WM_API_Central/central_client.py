import json, socket, ssl

STX, ETX, ENQ, ACK, NACK = 0x02, 0x03, 0x05, 0x06, 0x15

class CentralDown(Exception): pass

def _lrc(data):
    r = 0
    for b in data: r ^= b
    return r

class CentralClient:
    def __init__(self, host, port, token, timeout=5, tls=False):
        self.host, self.port, self.token, self.timeout, self.tls = host, port, token, timeout, tls

    def call(self, op, **datos):
        payload = f"API#{self.token}#" + json.dumps({"op": op, **datos}, ensure_ascii=True)
        raw = payload.encode("utf-8")
        try:
            s = socket.create_connection((self.host, self.port), timeout=self.timeout)
            if self.tls:
                ctx = ssl.create_default_context()
                ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
                s = ctx.wrap_socket(s, server_hostname=self.host)
            with s:
                f = s.makefile("rb")
                s.sendall(bytes([ENQ]))
                if f.read(1) != bytes([ACK]): raise CentralDown("sin ACK tras ENQ")
                s.sendall(bytes([STX]) + raw + bytes([ETX, _lrc(raw)]))
                if f.read(1) != bytes([ACK]): raise CentralDown("trama rechazada")
                while True:
                    b = f.read(1)
                    if not b:
                        raise CentralDown("conexión cerrada")
                    if b == bytes([STX]):
                        break
                body = bytearray()
                while (b := f.read(1)) != bytes([ETX]):
                    if not b: raise CentralDown("conexión cerrada")
                    body += b
                f.read(1)                       # LRC
                s.sendall(bytes([ACK]))
                return json.loads(body.decode("utf-8"))
        except (OSError, ValueError) as e:
            raise CentralDown(str(e))