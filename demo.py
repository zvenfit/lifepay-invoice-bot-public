#!/usr/bin/env python3
"""Run the loopback-only Telegram / LIFE PAY demo."""
import argparse
import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from billing import Billing, Denied
from chat import Chat


class DemoServer(ThreadingHTTPServer):
    daemon_threads = False

    def __init__(self, address, billing):
        self.chat = Chat(billing)
        self.stop_worker = threading.Event()
        super().__init__(address, DemoHandler)
        self.worker = threading.Thread(target=self.poll, daemon=True)
        self.worker.start()

    def poll(self):
        while not self.stop_worker.wait(1):
            try:
                self.chat.b.sync()
            except Exception:
                # Do not log payloads, links, or parameters from the synthetic API.
                logging.error("Не удалось выполнить цикл опроса; будет повтор.")

    def server_close(self):
        self.stop_worker.set()
        self.worker.join()
        super().server_close()


class DemoHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send_body(self, code, body, mime):
        self.send_response(code)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        self.end_headers()
        self.wfile.write(body)

    def json(self, code, result):
        self.send_body(code,json.dumps(result,ensure_ascii=False).encode(),"application/json; charset=utf-8")

    def local(self):
        permitted = {f"127.0.0.1:{self.server.server_port}", f"localhost:{self.server.server_port}"}
        return self.headers.get("Host") in permitted and (
            not self.headers.get("Origin") or self.headers["Origin"] == "http://" + self.headers["Host"])

    def do_GET(self):
        if not self.local():
            return self.json(403, {"error":"Требуется локальный адрес"})
        if urlsplit(self.path).path != "/":
            return self.json(404, {"error":"Адрес не найден"})
        self.send_body(200,Path(__file__).with_name("index.html").read_bytes(),"text/html; charset=utf-8")

    def do_POST(self):
        if not self.local():
            return self.json(403, {"error":"Требуется локальный адрес"})
        if self.path != "/api/chat":
            return self.json(404, {"error":"Адрес не найден"})
        if self.headers.get_content_type() != "application/json":
            return self.json(415, {"error":"Требуется JSON"})
        try:
            size = int(self.headers.get("Content-Length","0"))
            if not 0 < size <= 16384:
                raise ValueError("Некорректная длина запроса")
            result = self.server.chat.handle(json.loads(self.rfile.read(size)))
        except Denied as exc:
            return self.json(403, {"error":str(exc)})
        except (ValueError,KeyError,TypeError,OverflowError,OSError) as exc:
            # sqlite/OS failures are handled separately, without reflecting filenames.
            message = str(exc) if isinstance(exc,ValueError) else "Некорректные параметры"
            return self.json(400, {"error":message})
        self.json(200,result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port",type=int,default=8765)
    parser.add_argument("--db",type=Path,default=Path(__file__).with_name("demo.sqlite3"))
    parser.add_argument("--ttl",type=int,default=60,help="Срок ссылки в минутах (5–4320)")
    args = parser.parse_args()
    server = DemoServer(("127.0.0.1",args.port),Billing(args.db,args.ttl))
    print(f"Демо ZvenFit: http://127.0.0.1:{server.server_port}/",flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
