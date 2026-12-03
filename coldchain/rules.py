"""The guardian's decision rules in Python.

The live app runs these rules inside the Flink streaming agent (sql/03-create-agent.sql).
This copy drives the offline --mock dashboard and the tests, so both use the same logic.
"""

from __future__ import annotations

COOLING_FAULT_AMPS = 3.0


def flags(window: dict, temp_anomaly: bool = False) -> dict:
    """The truck_state flags for one window (same definitions as sql/02-truck-state.sql)."""
    out_of_range = window["cargo_temp_c"] > window["temp_max_c"] or window["cargo_temp_c"] < window["temp_min_c"]
    cooling_fault = window["compressor_amps"] < COOLING_FAULT_AMPS
    door_open = bool(window["door_open"])
    return {
        "temp_anomaly": bool(temp_anomaly),
        "out_of_range": out_of_range,
        "door_open": door_open,
        "cooling_fault": cooling_fault,
        "needs_attention": bool(temp_anomaly or out_of_range or door_open or cooling_fault),
    }


def decide(s: dict) -> dict:
    """Decision for one truck_state row that needs attention. Mirrors the agent prompt rules 1-5."""
    cargo, cust = s["cargo_type"].lower(), s["customer"]
    temp = f"{s['cargo_temp_c']:.1f}C (allowed {s['temp_min_c']:.0f} to {s['temp_max_c']:.0f}C)"
    if s["km_to_hub"] == 0:
        return _d("INSPECT", "MEDIUM", f"Truck is at {s['nearest_hub']} on backup cooling; cargo at {temp}.",
                  "Keep the cargo on backup cooling and hold it for a quality check.",
                  f"The {cargo} is safe at {s['nearest_hub']} and goes through a quality check before release.",
                  "The truck is already at the cold hub, so the risk is controlled. A quality check confirms the "
                  "cargo is still usable before it continues.")
    if s["door_open"] and not s["cooling_fault"]:
        return _d("INSPECT", "MEDIUM", f"Door is open; {cargo} temperature is rising to {temp}.",
                  "Close the door now and check the door seal at the next safe stop.", None,
                  "The open door explains the warming and the cooling unit still works, so the temperature "
                  "will recover. A diversion is not necessary.")
    if s["cooling_fault"] or s["out_of_range"]:
        if s["eta_destination_min"] > s["max_excursion_min"] and s["eta_hub_min"] < s["eta_destination_min"]:
            return _d("DIVERT TO HUB", "HIGH", f"Cooling has failed; {cargo} temperature is {temp}.",
                      f"Divert to {s['nearest_hub']} now ({s['eta_hub_min']} min away).",
                      f"Your {cargo} delivery is diverted to {s['nearest_hub']} to protect it; expect a delay.",
                      f"The destination is {s['eta_destination_min']} min away but the {cargo} can only stay out "
                      f"of range for {s['max_excursion_min']} min. {s['nearest_hub']} is "
                      f"{s['eta_hub_min']} min away, so the cargo is saved there.")
        return _d("CONTINUE", "MEDIUM", f"Cooling is weak; {cargo} temperature is {temp}.",
                  "Continue to the destination without stops.",
                  f"Your {cargo} arrives in {s['eta_destination_min']} min; unload it into cold storage at once.",
                  f"The destination is only {s['eta_destination_min']} min away, inside the "
                  f"{s['max_excursion_min']}-min limit, so the fastest safe action is to continue and warn {cust}.")
    if s["temp_anomaly"]:
        return _d("INSPECT", "MEDIUM", f"{cargo.capitalize()} temperature is rising unusually ({temp}).",
                  "Check the door seal and the load at the next safe stop.", None,
                  "The cooling unit works but the temperature pattern is unusual. An inspection finds the cause "
                  "before it becomes a loss.")
    return _d("CONTINUE", "LOW", f"{cargo.capitalize()} temperature is in range at {temp}.", "Continue as planned.", None,
              "All signals are normal.")


def _d(decision, risk, situation, driver, customer, reasoning) -> dict:
    return {
        "decision": decision,
        "risk_level": risk,
        "situation": situation,
        "driver_instruction": driver,
        "customer_message": customer,
        "reasoning": reasoning,
    }
