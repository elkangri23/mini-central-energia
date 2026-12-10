"""Publishes plausible solar production, household demand, and battery readings."""

from __future__ import annotations

import json
import math
import os
import random
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion


MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
INTERVAL = max(1, float(os.getenv("SIMULATOR_INTERVAL_SECONDS", "3")))
BATTERY_CAPACITY_KWH = max(0.1, float(os.getenv("BATTERY_CAPACITY_KWH", "15")))
BATTERY_CHARGE_EFFICIENCY = min(1.0, max(0.1, float(os.getenv("BATTERY_CHARGE_EFFICIENCY", "0.95"))))
BATTERY_DISCHARGE_EFFICIENCY = min(1.0, max(0.1, float(os.getenv("BATTERY_DISCHARGE_EFFICIENCY", "0.95"))))
DUPLICATE_EVERY = max(0, int(os.getenv("SIMULATOR_DUPLICATE_EVERY", "0")))
DELAY_EVERY = max(0, int(os.getenv("SIMULATOR_DELAY_EVERY", "0")))
DELAY_SECONDS = max(0.0, float(os.getenv("SIMULATOR_DELAY_SECONDS", "8")))
INVALID_EVERY = max(0, int(os.getenv("SIMULATOR_INVALID_EVERY", "0")))
INVALID_KIND = os.getenv("SIMULATOR_INVALID_KIND", "unit")
SIMULATOR_TIMEZONE = ZoneInfo(os.getenv("SIMULATOR_TIMEZONE", "Europe/Madrid"))
STATE_PATH = Path(os.getenv("SIMULATOR_STATE_PATH", "data/simulator-state.json"))
CONTROL_TOPIC = "energy/control/simulator"
TOPICS = {
    "production": ("energy/production", "kW"),
    "consumption": ("energy/consumption", "kW"),
    "battery": ("energy/battery", "%"),
}
connected = False
control_lock = threading.Lock()
control = {
    "paused": False,
    "duplicate_every": DUPLICATE_EVERY,
    "delay_every": DELAY_EVERY,
    "delay_seconds": DELAY_SECONDS,
    "invalid_every": INVALID_EVERY,
    "invalid_kind": INVALID_KIND,
}


def on_connect(client, userdata, flags, reason_code, properties) -> None:
    global connected
    connected = not reason_code.is_failure
    print("Simulador: conectado al broker" if connected else f"Simulador: conexión rechazada ({reason_code})", flush=True)
    if connected:
        client.subscribe(CONTROL_TOPIC, qos=1)


def on_message(client, userdata, message) -> None:
    if message.topic != CONTROL_TOPIC:
        return
    try:
        payload = json.loads(message.payload.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("la configuración debe ser un objeto")
        paused = payload.get("paused")
        duplicate_every = payload.get("duplicate_every")
        delay_every = payload.get("delay_every")
        delay_seconds = payload.get("delay_seconds")
        invalid_every = payload.get("invalid_every", control["invalid_every"])
        invalid_kind = payload.get("invalid_kind", control["invalid_kind"])
        if not isinstance(paused, bool):
            raise ValueError("paused no es booleano")
        if isinstance(duplicate_every, bool) or not isinstance(duplicate_every, int) or not 0 <= duplicate_every <= 10000:
            raise ValueError("duplicate_every fuera de rango")
        if isinstance(delay_every, bool) or not isinstance(delay_every, int) or not 0 <= delay_every <= 10000:
            raise ValueError("delay_every fuera de rango")
        if isinstance(delay_seconds, bool) or not isinstance(delay_seconds, (int, float)) or not math.isfinite(delay_seconds) or not 0 <= delay_seconds <= 300:
            raise ValueError("delay_seconds fuera de rango")
        if isinstance(invalid_every, bool) or not isinstance(invalid_every, int) or not 0 <= invalid_every <= 10000:
            raise ValueError("invalid_every fuera de rango")
        if invalid_kind not in ("unit", "range"):
            raise ValueError("invalid_kind debe ser 'unit' o 'range'")
        with control_lock:
            control.update({
                "paused": paused,
                "duplicate_every": duplicate_every,
                "delay_every": delay_every,
                "delay_seconds": float(delay_seconds),
                "invalid_every": invalid_every,
                "invalid_kind": invalid_kind,
            })
        print(f"Simulador: configuración actualizada {control}", flush=True)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError, OverflowError) as error:
        print(f"Simulador: configuración descartada ({error})", flush=True)


def get_control() -> dict:
    with control_lock:
        return dict(control)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties) -> None:
    global connected
    connected = False
    print("Simulador: conexión interrumpida; esperando reconexión", flush=True)


def make_readings(battery: float) -> tuple[dict[str, float], float]:
    now = datetime.now(SIMULATOR_TIMEZONE)
    hour = now.hour + now.minute / 60 + now.second / 3600
    daylight = max(0.0, math.sin(math.pi * (hour - 6) / 12)) if 6 <= hour <= 18 else 0.0
    cloud_cover = random.uniform(0.62, 1.0)
    production = max(0.0, 5.2 * daylight * cloud_cover + random.uniform(-0.08, 0.08))
    morning_peak = math.exp(-((hour - 8) / 1.8) ** 2)
    evening_peak = math.exp(-((hour - 20) / 2.2) ** 2)
    consumption = max(0.25, 0.58 + 0.65 * morning_peak + 1.15 * evening_peak + random.uniform(-0.12, 0.12))
    net_energy_kwh = (production - consumption) * INTERVAL / 3600
    battery_change = (
        net_energy_kwh * BATTERY_CHARGE_EFFICIENCY
        if net_energy_kwh >= 0
        else net_energy_kwh / BATTERY_DISCHARGE_EFFICIENCY
    )
    battery = min(95.0, max(12.0, battery + battery_change / BATTERY_CAPACITY_KWH * 100))
    return {
        "production": round(production, 2),
        "consumption": round(consumption, 2),
        "battery": round(battery, 1),
    }, battery


def load_battery_state() -> float:
    try:
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        if not isinstance(state, dict):
            raise ValueError("el archivo de estado no contiene un objeto")
        battery = state.get("battery_percent")
        if isinstance(battery, bool) or not isinstance(battery, (int, float)) or not math.isfinite(battery):
            raise ValueError("battery_percent no es un número finito")
        return min(95.0, max(12.0, float(battery)))
    except FileNotFoundError:
        print("Simulador: sin estado previo; batería inicial al 64 %", flush=True)
    except (OSError, json.JSONDecodeError, TypeError, ValueError, OverflowError) as error:
        print(f"Simulador: no se pudo leer el estado ({error}); batería inicial al 64 %", flush=True)
    return 64.0


def save_battery_state(battery: float) -> None:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = STATE_PATH.with_name(f"{STATE_PATH.name}.tmp")
    state = {
        "battery_percent": round(battery, 3),
        "saved_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
    }
    temporary_path.write_text(json.dumps(state), encoding="utf-8")
    os.replace(temporary_path, STATE_PATH)


def main() -> None:
    global connected
    client = mqtt.Client(CallbackAPIVersion.VERSION2, client_id="central-energia-simulator")
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    battery = load_battery_state()
    cycle = 0
    try:
        while True:
            settings = get_control()
            if connected and not settings["paused"]:
                cycle += 1
                delayed_cycle = settings["delay_every"] > 0 and cycle % settings["delay_every"] == 0
                duplicate_cycle = settings["duplicate_every"] > 0 and cycle % settings["duplicate_every"] == 0
                invalid_cycle = settings["invalid_every"] > 0 and cycle % settings["invalid_every"] == 0
                measured_at = datetime.now(timezone.utc)
                if delayed_cycle:
                    measured_at -= timedelta(seconds=settings["delay_seconds"])
                timestamp = measured_at.isoformat(timespec="milliseconds").replace("+00:00", "Z")
                readings, battery = make_readings(battery)
                for metric, value in readings.items():
                    topic, unit = TOPICS[metric]
                    payload = {
                        "event_id": str(uuid.uuid4()),
                        "timestamp": timestamp,
                        "source": "simulator-1",
                        "value": value,
                        "unit": unit,
                    }
                    if metric == "production" and invalid_cycle:
                        if settings["invalid_kind"] == "unit":
                            payload["unit"] = "W"
                        else:
                            payload["value"] = -1
                    encoded_payload = json.dumps(payload)
                    client.publish(topic, encoded_payload, qos=1)
                    if duplicate_cycle:
                        client.publish(topic, encoded_payload, qos=1)
                save_battery_state(battery)
                print(
                    f"Producción {readings['production']} kW · consumo {readings['consumption']} kW · batería {readings['battery']} %",
                    flush=True,
                )
            time.sleep(INTERVAL)
    except KeyboardInterrupt:
        pass
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
