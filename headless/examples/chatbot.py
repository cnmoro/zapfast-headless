"""Bot HTTP de exemplo. Execute com 'poll' ou 'webhook' para enviar respostas reais."""

import argparse
import hashlib
import hmac
import http.client
import json
import os
import sqlite3
import sys
import threading
import time
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlencode


class ApiError(Exception):
    def __init__(self, status):
        self.status = status
        super().__init__(f"HTTP {status}")


class ZapFast:
    def __init__(self):
        self.port = int(os.environ.get("ZAPFAST_PORT", "8787"))
        self.directory = Path(os.environ.get("ZAPFAST_DIR", Path.home() / ".zapfast-headless"))
        self.token = os.environ.get("ZAPFAST_TOKEN")
        if self.token is None:
            self.token = (self.directory / "token").read_text().strip()

    def request(self, route, *, query=None, payload=None):
        # Conexão local direta. Nunca use URLs de mensagens ou siga redirecionamentos.
        connection = http.client.HTTPConnection("127.0.0.1", self.port)
        path = "/v1/" + route
        if query:
            path += "?" + urlencode(
                {
                    k: str(v).lower() if isinstance(v, bool) else v
                    for k, v in query.items()
                    if v is not None
                }
            )
        headers = {"Authorization": "Bearer " + self.token}
        body = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload).encode()
        try:
            connection.request("POST" if body else "GET", path, body, headers)
            response = connection.getresponse()
            raw = response.read()
            if response.status != 200:
                raise ApiError(response.status)
            if route == "images":
                return response.getheader("Content-Type"), raw
            return json.loads(raw)
        finally:
            connection.close()

    def respond(self, cursor):
        # Reconsulte a mensagem. Ela pode ter sido removida ou trancada após o aviso.
        page = self.request(
            "events",
            query={
                "cursor": cursor - 1,
                "timeout_seconds": 0,
                "limit": 1,
            },
        )
        if not page["messages"] or page["messages"][0]["event_cursor"] != cursor:
            return
        message = page["messages"][0]
        if not is_command(message):
            return
        key = f"bot-exemplo-v1-{cursor}"
        try:
            result = self.request("sends", query={"request_id": key})
        except ApiError as error:
            if error.status != 404:
                raise
            # Personalize as respostas aqui. A chave independe do texto gerado.
            if message["kind"] == "text":
                reply = "pong"
            else:
                mime, data = self.request("images", query=message["image"]["arguments"])
                reply = f"Foto recebida ({mime}, {len(data)} bytes)."
            result = self.request(
                "messages",
                payload={
                    "chat": message["chat"],
                    "text": reply,
                    "request_id": key,
                },
            )
        if result["status"] in ("unknown", "rejected"):
            print(f"Confira {key} em GET /v1/sends ({result['status']}).", file=sys.stderr)


def is_command(message):
    if message["from_me"]:
        return False
    command = (message.get("text") or "").strip().lower()
    return (command == "/ping" and message["kind"] == "text") or (
        command == "/foto" and "image" in message
    )


class Inbox:
    """Persiste posições e tentativas. O conteúdo fica no ZapFast."""

    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS checkpoint (id INTEGER PRIMARY KEY, cursor INTEGER);
                CREATE TABLE IF NOT EXISTS jobs (
                    cursor INTEGER PRIMARY KEY, attempts INTEGER DEFAULT 0, due INTEGER DEFAULT 0
                );
            """)

    def save(self, messages, cursor=None):
        with closing(sqlite3.connect(self.path)) as db, db:
            for message in messages:
                if is_command(message):
                    db.execute(
                        "INSERT OR IGNORE INTO jobs(cursor) VALUES (?)", (message["event_cursor"],)
                    )
            if cursor is not None:
                db.execute("INSERT OR REPLACE INTO checkpoint VALUES (1, ?)", (cursor,))

    def poll_once(self, api):
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("SELECT cursor FROM checkpoint WHERE id=1").fetchone()
        if row is None:
            cursor = api.request("status")["monitoring"]["cursor"]
            self.save([], cursor)
        else:
            cursor = row[0]
        page = api.request("events", query={"cursor": cursor})
        self.save(page["messages"], page["cursor"])

    def process_one(self, api):
        with closing(sqlite3.connect(self.path)) as db, db:
            job = db.execute(
                "SELECT cursor, attempts FROM jobs WHERE due <= ? ORDER BY cursor LIMIT 1",
                (int(time.time()),),
            ).fetchone()
            if job is None:
                return False
            cursor, attempts = job
            try:
                api.respond(cursor)
            except (ApiError, OSError, http.client.HTTPException) as error:
                if isinstance(error, ApiError) and error.status in (400, 403, 404, 409, 415):
                    print(f"Evento {cursor} interrompido com HTTP {error.status}.", file=sys.stderr)
                else:
                    # Imagem em sincronização ou falha transitória. Outros chats continuam.
                    delay = min(3600, 2 ** min(12, attempts + 1))
                    db.execute(
                        "UPDATE jobs SET attempts=attempts+1,due=? WHERE cursor=?",
                        (int(time.time()) + delay, cursor),
                    )
                    return True
            db.execute("DELETE FROM jobs WHERE cursor=?", (cursor,))
            return True

    def run(self, api):
        while True:
            if not self.process_one(api):
                time.sleep(0.25)


def poll(api, inbox):
    while True:
        try:
            inbox.poll_once(api)
        except ApiError as error:
            if error.status < 500:
                raise
        except (OSError, http.client.HTTPException):
            pass
        else:
            continue
        time.sleep(1)


def verify(secret, headers, raw):
    stamp = headers["X-Zapfast-Timestamp"]
    signature = headers["X-Zapfast-Signature"]
    if not stamp or not signature or abs(time.time() - int(stamp)) > 300:
        raise ValueError("Assinatura ausente ou expirada")
    mac = hmac.new(secret, stamp.encode("ascii") + b".", hashlib.sha256)
    mac.update(raw)
    if not hmac.compare_digest("sha256=" + mac.hexdigest(), signature):
        raise ValueError("Assinatura inválida")
    event = json.loads(raw)
    if event["id"] != headers["X-Zapfast-Event-Id"]:
        raise ValueError("Evento divergente")
    return event


def webhook_server(api, inbox, port):
    secret = os.environ["ZAPFAST_WEBHOOK_SECRET"].encode()
    if len(secret) < 32 or secret == api.token.encode():
        raise ValueError("Use um segredo independente com pelo menos 32 caracteres")

    class Handler(BaseHTTPRequestHandler):
        timeout = 8  # Mesmo prazo de transporte do entregador local.

        def log_message(self, *args):
            pass

        def do_POST(self):
            if self.path != "/events":
                self.send_error(404)
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if size <= 0:
                    raise ValueError()
                if not self.headers.get("X-Zapfast-Signature", "").startswith("sha256="):
                    raise ValueError()
                raw = bytearray()
                while len(raw) < size:
                    chunk = self.rfile.read(min(65536, size - len(raw)))
                    if not chunk:
                        raise ValueError()
                    raw.extend(chunk)
                event = verify(secret, self.headers, raw)
            except (ValueError, TypeError, KeyError):
                self.send_error(401)
                return
            try:
                if event["type"] == "message.received":
                    if "event_cursor" in event["data"]:
                        inbox.save([event["data"]])
                    else:
                        print("Webhook antigo sem cursor. Ignorado.", file=sys.stderr)
            except sqlite3.Error:
                self.send_error(503)  # A fila do ZapFast tentará entregar novamente.
                return
            self.send_response(204)
            self.end_headers()

    return HTTPServer(("127.0.0.1", port), Handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["poll", "webhook"])
    parser.add_argument("--state", type=Path, help="Banco de posições exclusivo desta conta e bot")
    parser.add_argument(
        "--port", type=int, default=9000, help="Porta local do receptor de webhooks"
    )
    args = parser.parse_args()
    api = ZapFast()
    inbox = Inbox(args.state or api.directory / "chatbot.db")
    if args.mode == "poll":
        threading.Thread(target=inbox.run, args=(api,), daemon=True).start()
        poll(api, inbox)
    else:
        with webhook_server(api, inbox, args.port) as server:
            threading.Thread(target=inbox.run, args=(api,), daemon=True).start()
            server.serve_forever()


if __name__ == "__main__":
    main()
