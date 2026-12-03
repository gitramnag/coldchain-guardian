"""Offline feed for the dashboard (``cc-dashboard --mock``): no Kafka, no Confluent account.

It builds the same 10-second windows that Flink builds, sets the same flags, and uses the
same decision rules as the agent prompt (coldchain.rules).
"""

from __future__ import annotations

import random
import threading
import time
from datetime import datetime, timezone

from coldchain import fleet, rules


def window_row(truck: fleet.Truck, w: int, rng: random.Random) -> dict:
    readings = [fleet.reading(truck, w, rng) for _ in range(fleet.READINGS_PER_WINDOW)]
    last = readings[-1]
    avg = lambda k: sum(r[k] for r in readings) / len(readings)  # noqa: E731
    row = {k: last[k] for k in ("truck_id", "origin", "destination", "cargo_type", "customer", "cargo_value_inr",
                                "temp_min_c", "temp_max_c", "max_excursion_min", "nearest_hub")}
    row.update(
        cargo_temp_c=round(avg("cargo_temp_c"), 2),
        ambient_temp_c=round(avg("ambient_temp_c"), 1),
        door_open=any(r["door_open"] for r in readings),
        compressor_amps=round(avg("compressor_amps"), 2),
        speed_kph=round(avg("speed_kph"), 1),
        lat=avg("lat"), lon=avg("lon"),
        km_to_destination=min(r["km_to_destination"] for r in readings),
        eta_destination_min=min(r["eta_destination_min"] for r in readings),
        km_to_hub=min(r["km_to_hub"] for r in readings),
        eta_hub_min=min(r["eta_hub_min"] for r in readings),
    )
    return row


def mock_anomaly(truck: fleet.Truck, row: dict, w: int) -> bool:
    """Stand-in for ML_DETECT_ANOMALIES: a jump of more than 1.5C over the setpoint, after 12 windows."""
    return w >= 12 and row["cargo_temp_c"] - truck.setpoint_c > 1.5


def shift(seed: int = 7):
    """Yield (window, truck_state rows, decisions) for one shift."""
    rng = random.Random(seed)
    for w in range(fleet.SHIFT_WINDOWS):
        states, decisions = [], []
        for truck in fleet.FLEET:
            row = window_row(truck, w, rng)
            row.update(rules.flags(row, mock_anomaly(truck, row, w)))
            states.append(row)
            if row["needs_attention"]:
                decisions.append({**{k: row[k] for k in ("truck_id", "cargo_type", "customer", "cargo_value_inr",
                                                          "cargo_temp_c", "temp_min_c", "temp_max_c")},
                                  **rules.decide(row)})
        yield w, states, decisions


def run(store, seconds_per_window: float) -> threading.Thread:
    def loop():
        while True:
            for w, states, decisions in shift():
                now = datetime.now(timezone.utc).isoformat(timespec="seconds")
                for s in states:
                    store.put_state({**s, "window_end_time": now, "window": w})
                for d in decisions:
                    store.put_decision({**d, "window_end_time": now, "window": w})
                time.sleep(seconds_per_window)

    t = threading.Thread(target=loop, daemon=True, name="mock-feed")
    t.start()
    return t
