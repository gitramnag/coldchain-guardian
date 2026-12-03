"""``uv run cc-dashboard``: the Cold-Chain Control Tower at http://localhost:8002.

  uv run cc-dashboard            # live: reads truck_state and shipment_decisions from Kafka
  uv run cc-dashboard --mock     # offline demo, no Confluent account needed

Standard library HTTP server; the page polls /api/state every 2 seconds.
"""

from __future__ import annotations

import argparse
import json
import threading
import time
import uuid
import webbrowser
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

STATIC = Path(__file__).resolve().parent / "static"
STATE_TOPIC, DECISION_TOPIC = "truck_state", "shipment_decisions"


class Store:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.trucks: dict[str, dict] = {}
        self.decisions: deque[dict] = deque(maxlen=60)
        self.saved_inr = 0.0
        self.total_decisions = 0
        self._saved_keys: set[tuple] = set()
        self.mode = "starting"
        self.error = ""

    def put_state(self, row: dict) -> None:
        with self.lock:
            self.trucks[row["truck_id"]] = row

    def put_decision(self, row: dict) -> None:
        with self.lock:
            self.total_decisions += 1
            # The agent runs on every window while a truck needs attention. Keep one feed entry per
            # (truck, decision) streak and update it in place, so the feed does not repeat itself.
            same = next((d for d in self.decisions if d["truck_id"] == row["truck_id"]), None)
            if same is not None and same.get("decision") == row.get("decision"):
                same.update(row, updates=same.get("updates", 1) + 1)
            else:
                self.decisions.appendleft(row)
            key = (row["truck_id"], row.get("customer"))
            if (row.get("decision") or "").upper().startswith("DIVERT") and key not in self._saved_keys:
                self._saved_keys.add(key)
                self.saved_inr += float(row.get("cargo_value_inr") or 0)

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "mode": self.mode,
                "error": self.error,
                "trucks": sorted(self.trucks.values(), key=lambda r: r["truck_id"]),
                "decisions": list(self.decisions),
                "saved_inr": self.saved_inr,
                "total_decisions": self.total_decisions,
                "server_time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }


def _plain(value):
    if isinstance(value, datetime):
        return value.isoformat(timespec="seconds")
    return value


def consume(store: Store, card: dict[str, str]) -> None:
    from confluent_kafka import Consumer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    from coldchain import creds

    deser = AvroDeserializer(SchemaRegistryClient(creds.sr_conf(card)), schema_str=None)
    consumer = Consumer({**creds.kafka_conf(card), "group.id": f"cc-dashboard-{uuid.uuid4().hex[:8]}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([STATE_TOPIC, DECISION_TOPIC])
    store.mode = "live"
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            store.error = str(msg.error())
            continue
        try:
            row = deser(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
        except Exception as e:  # noqa: BLE001
            store.error = f"decode {msg.topic()}: {e}"
            continue
        if not row:
            continue
        row = {k: _plain(v) for k, v in row.items()}
        (store.put_state if msg.topic() == STATE_TOPIC else store.put_decision)(row)


def make_handler(store: Store):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def _send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):  # noqa: N802
            # Answer only requests addressed to this machine (blocks DNS-rebinding pages).
            host = (self.headers.get("Host") or "").rsplit(":", 1)[0].strip("[]").lower()
            if host not in ("localhost", "127.0.0.1", "::1"):
                return self._send(403, b"forbidden", "text/plain")
            path = self.path.split("?", 1)[0]
            if path == "/api/state":
                return self._send(200, json.dumps(store.snapshot(), default=str).encode(), "application/json")
            if path == "/healthz":
                return self._send(200, b'{"status":"ok"}', "application/json")
            name = "index.html" if path in ("/", "") else path.lstrip("/")
            f = (STATIC / name).resolve()
            if STATIC not in f.parents or not f.is_file():
                return self._send(404, b"not found", "text/plain")
            ctype = {".html": "text/html", ".js": "text/javascript", ".css": "text/css"}.get(f.suffix, "text/plain")
            return self._send(200, f.read_bytes(), ctype + "; charset=utf-8")

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description="Cold-Chain Control Tower dashboard")
    parser.add_argument("--mock", action="store_true", help="Offline demo feed, no Confluent account needed")
    parser.add_argument("--creds", help="Settings file (default: .env in the repo root)")
    parser.add_argument("--port", type=int, default=8002)
    parser.add_argument("--mock-speed", type=float, default=2.0, help="Seconds per window in --mock (default 2)")
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args()
    from coldchain.setup_flink import utf8_console

    utf8_console()
    store = Store()
    if args.mock:
        from coldchain import mock

        store.mode = "mock"
        mock.run(store, args.mock_speed)
    else:
        from coldchain import creds

        card = creds.load(args.creds)
        threading.Thread(target=consume, args=(store, card), daemon=True, name="kafka").start()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(store))
    url = f"http://localhost:{args.port}"
    print(f"Cold-Chain Control Tower: {url}  ({'offline demo' if args.mock else 'live from Confluent Cloud'})")
    if not args.no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        server.server_close()
        time.sleep(0.1)


if __name__ == "__main__":
    main()
