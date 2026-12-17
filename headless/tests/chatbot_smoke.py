"""Called by the Rust test with an isolated profile and synthetic WhatsApp transport."""

import http.client
import os
import socket
import sqlite3
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
from chatbot import ApiError, Inbox, ZapFast, webhook_server


def main():
    assert os.environ["ZAPFAST_PORT"] == "0" and os.environ["ZAPFAST_TOKEN"]
    socket.setdefaulttimeout(8)
    api = ZapFast()
    assert api.port == 0  # Never use a running profile.
    path = Path(os.environ["ZAPFAST_DIR"]) / "example-test.db"
    inbox = Inbox(path)
    with webhook_server(api, inbox, 0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        print(server.server_port, flush=True)
        # The parent delivers actual signed webhooks before handing us the API port.
        api.port = int(input())
        conn = http.client.HTTPConnection("127.0.0.1", server.server_port)
        conn.request(
            "POST",
            "/events",
            b"{}",
            {
                "X-Zapfast-Timestamp": str(int(time.time())),
                "X-Zapfast-Signature": "sha256=invalid",
            },
        )
        assert conn.getresponse().status == 401
        conn.close()
        server.shutdown()

    assert api.request("status")["send_enabled"]
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT cursor FROM jobs ORDER BY cursor").fetchall() == [(1,), (2,)]
    # The same two commands arrive via HTTP after the webhook receiver restarts.
    inbox = Inbox(path)
    inbox.save([], 0)
    inbox.poll_once(api)
    assert api.request("events", query={"cursor": 0, "timeout_seconds": 0})["cursor"] == 4

    class Synchronizing(ZapFast):
        def request(self, route, **kwargs):
            if route == "images":
                raise ApiError(202)
            return super().request(route, **kwargs)

    pending = Synchronizing()
    pending.port = api.port
    assert inbox.process_one(pending)
    assert inbox.process_one(api)  # /ping proceeds while the photo is pending.
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT cursor,attempts FROM jobs").fetchall() == [(1, 1)]
        db.execute("UPDATE jobs SET due=0")
    inbox = Inbox(path)
    assert inbox.process_one(api)
    assert not inbox.process_one(api)

    inbox.save([], 0)
    inbox.poll_once(api)
    for cursor in (1, 2):
        assert inbox.process_one(api)
        status = api.request("sends", query={"request_id": f"bot-exemplo-v1-{cursor}"})
        assert status["status"] == "submitted"
    assert not inbox.process_one(api)


if __name__ == "__main__":
    main()
