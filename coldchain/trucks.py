"""``uv run cc-trucks``: send live sensor readings for 6 refrigerated trucks to Kafka.

Run ``uv run cc-setup`` first: it creates the truck_readings table, which registers the
Avro schema this producer uses.

  uv run cc-trucks            # loop shifts forever (Ctrl-C to stop)
  uv run cc-trucks --once     # one 10-minute shift
"""

from __future__ import annotations

import argparse
import time

from coldchain import creds, fleet

TOPIC = "truck_readings"


def main() -> None:
    parser = argparse.ArgumentParser(description="Send live refrigerated-truck readings to Confluent Cloud")
    parser.add_argument("--creds", help="Settings file (default: .env in the repo root)")
    parser.add_argument("--once", action="store_true", help="Run one shift and stop")
    args = parser.parse_args()
    from coldchain.setup_flink import utf8_console

    utf8_console()

    from confluent_kafka import Producer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    card = creds.load(args.creds)
    sr = SchemaRegistryClient(creds.sr_conf(card))
    try:
        sr.get_latest_version(f"{TOPIC}-value")
    except Exception as e:  # noqa: BLE001
        raise SystemExit(f"No schema for {TOPIC} yet ({e}). Run `uv run cc-setup` first; it creates the table and its schema.") from e
    ser = AvroSerializer(sr, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True})
    producer = Producer(creds.kafka_conf(card))
    ctx = SerializationContext(TOPIC, MessageField.VALUE)

    print(f"Sending {len(fleet.FLEET)} trucks to {TOPIC}: one reading per truck every {fleet.READING_SEC}s, "
          f"{fleet.WINDOW_SEC}s windows, {fleet.SHIFT_WINDOWS}-window shift (~{fleet.SHIFT_WINDOWS * fleet.WINDOW_SEC // 60} min).")
    # Start on a window boundary so each window gets all 5 readings.
    start = (int(time.time()) // fleet.WINDOW_SEC + 1) * fleet.WINDOW_SEC
    time.sleep(max(0.0, start - time.time()))
    tick, last_w = 0, -1
    try:
        while True:
            w = (tick * fleet.READING_SEC) // fleet.WINDOW_SEC
            if args.once and w >= fleet.SHIFT_WINDOWS:
                break
            sw = w % fleet.SHIFT_WINDOWS
            if w != last_w:
                note = fleet.describe(sw)
                print(f"[window {sw:2d}] {note}" if note else f"[window {sw:2d}]", flush=True)
                last_w = w
            now_ms = int(time.time() * 1000)
            for truck in fleet.FLEET:
                r = fleet.reading(truck, sw)
                r["event_time"] = now_ms
                producer.produce(TOPIC, key=truck.truck_id.encode(), value=ser(r, ctx))
            producer.poll(0)
            tick += 1
            time.sleep(max(0.0, start + tick * fleet.READING_SEC - time.time()))
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
