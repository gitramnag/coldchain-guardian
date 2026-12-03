"""Six refrigerated trucks and the scripted incidents of one 10-minute shift.

Time is sped up for the demo. One window is 10 seconds of wall-clock time; each truck
sends one reading every 2 seconds (5 readings per window). A shift is 60 windows and
then it repeats.

Scripted incidents (window numbers in a shift):
  TRK-03 frozen seafood  w18-19  door left open at a stop; the compressor recovers it   -> INSPECT
  TRK-01 vaccines        w24     compressor fails 81 km from Mumbai; hub is 14 km away  -> DIVERT
                         w32     reaches the hub; a backup unit cools the cargo back down
  TRK-05 vaccines        w44     compressor weakens 8 km from Jaipur                    -> CONTINUE + warn customer
All other trucks stay normal. The first 12 windows are quiet so anomaly detection can learn.
"""

from __future__ import annotations

import random
from dataclasses import dataclass

WINDOW_SEC = 10
READING_SEC = 2
READINGS_PER_WINDOW = WINDOW_SEC // READING_SEC
SHIFT_WINDOWS = 60
PLANNING_KPH = 60.0  # ETA = km at an average 60 km/h, so minutes == km

DOOR_TRUCK, DOOR_WINDOWS = "TRK-03", (18, 19)
FAIL_TRUCK, FAIL_WINDOW, HUB_ARRIVAL_WINDOW = "TRK-01", 24, 32
WEAK_TRUCK, WEAK_WINDOW, WEAK_ARRIVAL_WINDOW = "TRK-05", 44, 50


@dataclass(frozen=True)
class Truck:
    truck_id: str
    origin: str
    destination: str
    origin_latlon: tuple[float, float]
    dest_latlon: tuple[float, float]
    route_km: float
    cargo_type: str
    customer: str
    cargo_value_inr: float
    temp_min_c: float
    temp_max_c: float
    setpoint_c: float
    max_excursion_min: int
    nearest_hub: str
    hub_km: float
    start_progress: float
    trip_windows: int
    ambient_c: float


FLEET: tuple[Truck, ...] = (
    Truck("TRK-01", "Pune", "Mumbai", (18.52, 73.86), (19.08, 72.88), 150, "Vaccines", "CityCare Hospitals",
          42_000_000, 2.0, 8.0, 5.0, 30, "Lonavala Cold Hub", 14, 0.10, 60, 31),
    Truck("TRK-02", "Ahmedabad", "Mumbai", (23.02, 72.57), (19.08, 72.88), 525, "Dairy", "FreshDaily Retail",
          1_800_000, 2.0, 6.0, 4.0, 60, "Vadodara Cold Hub", 22, 0.20, 60, 33),
    Truck("TRK-03", "Bengaluru", "Chennai", (12.97, 77.59), (13.08, 80.27), 345, "Frozen seafood", "OceanBite Foods",
          3_500_000, -25.0, -15.0, -19.0, 45, "Vellore Cold Hub", 18, 0.15, 60, 30),
    Truck("TRK-04", "Hyderabad", "Bengaluru", (17.39, 78.49), (12.97, 77.59), 570, "Insulin", "MediPlus Pharmacies",
          26_000_000, 2.0, 8.0, 5.0, 30, "Anantapur Cold Hub", 25, 0.30, 60, 34),
    Truck("TRK-05", "Delhi", "Jaipur", (28.61, 77.21), (26.91, 75.79), 280, "Vaccines", "Rajasthan Health Mission",
          38_000_000, 2.0, 8.0, 5.0, 30, "Kotputli Cold Hub", 60, 0.75, 50, 29),
    Truck("TRK-06", "Kolkata", "Bhubaneswar", (22.57, 88.36), (20.30, 85.82), 440, "Ice cream", "ScoopCo",
          1_200_000, -25.0, -18.0, -22.0, 40, "Balasore Cold Hub", 20, 0.25, 60, 32),
)
BY_ID = {t.truck_id: t for t in FLEET}


def _noise(amplitude: float, rng: random.Random) -> float:
    return rng.uniform(-amplitude, amplitude)


def progress(truck: Truck, w: int) -> float:
    """Share of the route done in window w (0..1). TRK-01 stops at the hub after the divert."""
    if truck.truck_id == FAIL_TRUCK and w >= HUB_ARRIVAL_WINDOW:
        w = HUB_ARRIVAL_WINDOW - 1
    done = min(w, truck.trip_windows) / truck.trip_windows
    return min(1.0, truck.start_progress + (1.0 - truck.start_progress) * done)


def cargo_temp_target(truck: Truck, w: int) -> float:
    """The window-average cargo temperature the script wants for window w."""
    sp = truck.setpoint_c
    if truck.truck_id == FAIL_TRUCK and w >= FAIL_WINDOW:
        peak = sp + 0.9 * (HUB_ARRIVAL_WINDOW - FAIL_WINDOW)
        if w < HUB_ARRIVAL_WINDOW:
            return sp + 0.9 * (w - FAIL_WINDOW + 1)
        return max(sp, peak - 1.2 * (w - HUB_ARRIVAL_WINDOW + 1))
    if truck.truck_id == DOOR_TRUCK:
        return {18: sp + 2.5, 19: sp + 5.0, 20: sp + 3.0, 21: sp + 1.0}.get(w, sp)
    if truck.truck_id == WEAK_TRUCK and w >= WEAK_WINDOW:
        peak = sp + 0.6 * (WEAK_ARRIVAL_WINDOW - WEAK_WINDOW + 1)
        if w <= WEAK_ARRIVAL_WINDOW:
            return sp + 0.6 * (w - WEAK_WINDOW + 1)
        return max(sp, peak - 1.5 * (w - WEAK_ARRIVAL_WINDOW))
    return sp


def compressor_amps_target(truck: Truck, w: int) -> float:
    if truck.truck_id == FAIL_TRUCK and w >= FAIL_WINDOW:
        return 0.0 if w < HUB_ARRIVAL_WINDOW else 12.0  # backup unit at the hub
    if truck.truck_id == DOOR_TRUCK and 18 <= w <= 21:
        return 14.0  # working hard to pull the temperature back down
    if truck.truck_id == WEAK_TRUCK and WEAK_WINDOW <= w <= WEAK_ARRIVAL_WINDOW:
        return 1.5
    return 9.0


def is_stopped(truck: Truck, w: int) -> bool:
    if truck.truck_id == DOOR_TRUCK and w in DOOR_WINDOWS:
        return True
    if truck.truck_id == FAIL_TRUCK and w >= HUB_ARRIVAL_WINDOW:
        return True
    return progress(truck, w) >= 1.0


def km_to_hub(truck: Truck, w: int) -> float:
    if truck.truck_id == FAIL_TRUCK and w >= FAIL_WINDOW:
        if w >= HUB_ARRIVAL_WINDOW:
            return 0.0
        return round(max(0.5, truck.hub_km - 1.6 * (w - FAIL_WINDOW)), 1)
    return truck.hub_km


def reading(truck: Truck, w: int, rng: random.Random | None = None) -> dict:
    """One sensor reading for truck in shift window w (0..59). event_time is added by the caller."""
    rng = rng or random
    w = w % SHIFT_WINDOWS
    p = progress(truck, w)
    (lat0, lon0), (lat1, lon1) = truck.origin_latlon, truck.dest_latlon
    km_dest = round(truck.route_km * (1.0 - p), 1)
    hub = km_to_hub(truck, w)
    stopped = is_stopped(truck, w)
    amps = compressor_amps_target(truck, w)
    return {
        "truck_id": truck.truck_id,
        "origin": truck.origin,
        "destination": truck.destination,
        "cargo_type": truck.cargo_type,
        "customer": truck.customer,
        "cargo_value_inr": float(truck.cargo_value_inr),
        "temp_min_c": float(truck.temp_min_c),
        "temp_max_c": float(truck.temp_max_c),
        "max_excursion_min": int(truck.max_excursion_min),
        "cargo_temp_c": round(cargo_temp_target(truck, w) + _noise(0.25, rng), 2),
        "ambient_temp_c": round(truck.ambient_c + _noise(0.5, rng), 1),
        "door_open": truck.truck_id == DOOR_TRUCK and w in DOOR_WINDOWS,
        "compressor_amps": round(max(0.0, amps + (_noise(0.4, rng) if amps else 0.0)), 2),
        "speed_kph": 0.0 if stopped else round(62.0 + _noise(8.0, rng), 1),
        "lat": round(lat0 + (lat1 - lat0) * p, 4),
        "lon": round(lon0 + (lon1 - lon0) * p, 4),
        "km_to_destination": km_dest,
        "eta_destination_min": int(round(km_dest / PLANNING_KPH * 60)),
        "nearest_hub": truck.nearest_hub,
        "km_to_hub": float(hub),
        "eta_hub_min": int(round(hub / PLANNING_KPH * 60)),
    }


def describe(w: int) -> str:
    """One line about what happens in window w, for the producer's console."""
    w = w % SHIFT_WINDOWS
    events = {
        0: "shift starts: 6 trucks on the road",
        12: "anomaly detection has 12 windows of history",
        DOOR_WINDOWS[0]: "TRK-03 door open at a stop (frozen seafood warming)",
        DOOR_WINDOWS[1] + 1: "TRK-03 door closed, compressor recovering",
        FAIL_WINDOW: "TRK-01 compressor FAILED (vaccines, 81 km from Mumbai)",
        HUB_ARRIVAL_WINDOW: "TRK-01 at Lonavala Cold Hub, backup unit cooling",
        WEAK_WINDOW: "TRK-05 compressor weak (vaccines, 8 km from Jaipur)",
        WEAK_ARRIVAL_WINDOW: "TRK-05 arrived at Jaipur",
        SHIFT_WINDOWS - 1: "shift ends, next shift starts",
    }
    return events.get(w, "")
