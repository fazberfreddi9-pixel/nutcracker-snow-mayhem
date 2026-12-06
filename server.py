from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
HTML_FILE = BASE_DIR / "комбо12.html"
PORT = 8000

# Простейшее общее состояние для мультиплеера / API в памяти
GAME_STATE = {
    "players": {},
    "events": []
}


class GameHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(BASE_DIR), **kwargs)

    def _send_json(self, payload, status=200):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/" or self.path.startswith("/?"):
            if not HTML_FILE.exists():
                self.send_error(404, "комбо12.html не найден")
                return
            content = HTML_FILE.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(content)
            return
        if self.path.startswith("/socket.io"):
            body = b'0{"sid":"demo-sid","upgrades":[],"pingInterval":25000,"pingTimeout":20000}'
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/api/ping":
            self._send_json({"ok": True, "game": "комбо12.html"})
            return

        if self.path == "/api/state":
            self._send_json(GAME_STATE)
            return

        super().do_GET()

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception:
            self._send_json({"ok": False, "error": "Некорректный JSON"}, status=400)
            return
        if self.path.startswith("/socket.io"):
         self._send_json({"ok": True})
         return
        if self.path == "/api/state":
            player_id = str(body.get("playerId", "anon"))
            GAME_STATE["players"][player_id] = body.get("data", body)
            if "event" in body:
                GAME_STATE["events"].append(body["event"])
                GAME_STATE["events"] = GAME_STATE["events"][-100:]
            self._send_json({"ok": True, "state": GAME_STATE})
            return

        self._send_json({"ok": False, "error": "Неизвестный маршрут"}, status=404)

    def log_message(self, format, *args):
        print(f"[HTTP] {self.address_string()} - {format % args}")


if __name__ == "__main__":
    os.chdir(BASE_DIR)
    server = ThreadingHTTPServer(("127.0.0.1", PORT), GameHandler)
    print(f"Сервер запущен: http://127.0.0.1:{PORT}")
    print("Открывает файл:", HTML_FILE)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nСервер остановлен.")