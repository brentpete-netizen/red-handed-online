#!/usr/bin/env python3
"""Local server for Red Handed Online. Needs only Python 3.  Run:  python3 serve.py [port]"""
import base64, hashlib, json, os, socket, struct, sys, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
rooms = {}                      # code -> {"host": Sock, "clients": {cid: Sock}}
lock = threading.Lock()
next_id = [0]


class Sock:
    def __init__(self, handler):
        self.r, self.c, self.wlock = handler.rfile, handler.connection, threading.Lock()

    def frame(self, op, data):
        n = len(data)
        if n < 126:     head = struct.pack("!BB", 0x80 | op, n)
        elif n < 65536: head = struct.pack("!BBH", 0x80 | op, 126, n)
        else:           head = struct.pack("!BBQ", 0x80 | op, 127, n)
        try:
            with self.wlock:
                self.c.sendall(head + data)
        except OSError:
            pass

    def send(self, obj):
        self.frame(1, json.dumps(obj, separators=(",", ":")).encode())

    def close(self):
        self.frame(8, b"")
        try:
            self.c.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def exact(self, n):
        b = self.r.read(n)
        if len(b) < n:
            raise ConnectionError
        return b

    def messages(self):
        buf = b""
        while True:
            b1, b2 = self.exact(2)
            op, n = b1 & 0x0F, b2 & 0x7F
            if n == 126:   n = struct.unpack("!H", self.exact(2))[0]
            elif n == 127: n = struct.unpack("!Q", self.exact(8))[0]
            if n + len(buf) > 4_000_000:
                return
            mask = self.exact(4) if b2 & 0x80 else b"\0\0\0\0"
            data = bytes(x ^ mask[i & 3] for i, x in enumerate(self.exact(n)))
            if op == 8:
                return
            if op == 9:
                self.frame(10, data)
            elif op in (0, 1, 2):
                buf += data
                if b1 & 0x80:
                    try:
                        yield json.loads(buf)
                    except ValueError:
                        pass
                    buf = b""


def host(ws, code):
    with lock:
        taken = code in rooms
        if not taken:
            room = rooms[code] = {"host": ws, "clients": {}}
    if taken:
        ws.send({"_": "err", "e": "taken"})
        return
    print(f"Room {code} opened")
    try:
        ws.send({"_": "ok"})
        for m in ws.messages():
            c = room["clients"].get(m.get("cid"))
            if c and m.get("_") == "to":     c.send(m.get("d"))
            elif c and m.get("_") == "kick": c.close()
    finally:
        with lock:
            rooms.pop(code, None)
            left = list(room["clients"].values())
        for c in left:
            c.send({"_": "hostleft"})
        print(f"Room {code} closed")


def client(ws, code):
    with lock:
        room = rooms.get(code)
        if room:
            next_id[0] += 1
            cid = str(next_id[0])
            room["clients"][cid] = ws
    if not room:
        ws.send({"_": "err"})
        return
    try:
        room["host"].send({"_": "join", "cid": cid})
        ws.send({"_": "ready"})
        for m in ws.messages():
            if not (isinstance(m, dict) and m.get("_") == "ping"):
                room["host"].send({"_": "msg", "cid": cid, "d": m})
    finally:
        with lock:
            room["clients"].pop(cid, None)
        room["host"].send({"_": "leave", "cid": cid})


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/ws":
            return self.websocket(parse_qs(url.query))
        if url.path not in ("/", "/index.html"):
            return self.send_error(404)
        with open(PAGE, "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def websocket(self, q):
        key = self.headers.get("Sec-WebSocket-Key")
        origin = self.headers.get("Origin")
        if not key or (origin and urlparse(origin).netloc != self.headers.get("Host")):
            return self.send_error(403)
        accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
        self.send_response(101)
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", accept)
        self.end_headers()
        self.close_connection = True
        ws = Sock(self)
        try:
            if "probe" in q:
                ws.send({"_": "relay"})
                for _ in ws.messages():
                    pass
                return
            code = q.get("room", [""])[0].upper()
            {"host": host, "client": client}.get(q.get("role", [""])[0], lambda *a: None)(ws, code)
        except (OSError, ValueError):
            pass


def lan_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))
        return s.getsockname()[0]
    except OSError:
        return None
    finally:
        s.close()


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    try:
        server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    except OSError:
        sys.exit(f"Port {port} is busy. Try:  python3 serve.py {port + 1}")
    server.daemon_threads = True
    print(f"\nRed Handed is running.\n  On this computer:      http://localhost:{port}")
    if lan_ip():
        print(f"  Others on your Wi-Fi:  http://{lan_ip()}:{port}")
    print("\nKeep this window open while you play. Press Ctrl+C to stop.\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
