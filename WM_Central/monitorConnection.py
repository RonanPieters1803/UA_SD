STX, ETX, ENQ, ACK, NACK, EOT = 0x02, 0x03, 0x05, 0x06, 0x15, 0x04

class MonitorConnection: #Connection TCP con una WS
    def __init__(self, sock):
        self.sock = sock
        self.reader = sock.makefile("rb")
        self.ws_id = None

    def read_byte(self) -> int:
        b = self.reader.read(1)
        if not b:
            raise ConnectionError("Conexión cerrada")
        return b[0]

    def read_frame_body(self):
        data = bytearray()
        while True:
            b = self.read_byte()
            if b == ETX:
                break
            data.append(b)
        return bytes(data), self.read_byte()

    def close(self):
        for closer in (self.reader.close, self.sock.close):
            try:
                closer()
            except OSError:
                pass