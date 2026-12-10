"""Publishes plausible solar production, household demand, and battery readings."""

from __future__ import annotations

import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion


MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
INTERVAL = max(1, float(os.getenv("SIMULATOR_INTERVAL_SECONDS", "3")))
DUPLICATE_EVERY = max(0, int(os.getenv("SIMULATOR_DUPLICATE_EVERY", "0")))
DELAY_EVERY = max(0, int(os.getenv("SIMULATOR_DELAY_EVERY", "0")))
DELAY_SECONDS = max(0.0, float(os.getenv("SIMULATOR_DELAY_SECONDS", "8")))
TOPICS = {
    "production": ("energy/production", "kW"),
    "consumption": ("energy/consumption", "kW"),
    "battery": ("energy/battery", "%"),
}
connected = False


def on_connect(client, userdata, flags, reason_code, properties) -> None:
    global connected
    connected = not reason_code.is_failure
    print("Simulador: conectado al broker" if connected else f"Simulador: conexión rechazada ({reason_code})", flush=True)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties) -> None:
    global connected
    connected = False
    print("Simulador: conexión interrumpida; esperando reconexión", flush=True)


def make_readings(battery: float) -> tuple[dict[str, float], float]:
    now = datetime.now().astimezone()
    hour = now.hour + now.minute / 60 + now.second / 3600
    daylight = max(0.0, math.sin(math.pi * (hour - 6) / 12)) if 6 <= hour <= 18 else 0.0
    cloud_cover = random.uniform(0.62, 1.0)
    production = max(0.0, 5.2 * daylight * cloud_cover + random.uniform(-0.08, 0.08))
    morning_peak = math.exp(-((hour - 8) / 1.8) ** 2)
    evening_peak = math.exp(-((hour - 20) / 2.2) ** 2)
    consumption = max(0.25, 0.58 + 0.65 * morning_peak + 1.15 * evening_peak + random.uniform(-0.12, 0.12))
    battery = min(95.0, max(12.0, battery + (production - consumption) * INTERVAL / 60 * 1.2))
    return {
        "production": round(production, 2),
        "consumption": round(consumption, 2),
        "battery": round(battery, 1),
    }, battery


def main() -> None:
    global connected
    client = mqtt.Client(CallbackAPIVersion.VERSION2, client_id="central-energia-simulator")
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    battery = 64.0
    cycle = 0
    try:
        while True:
            if connected:
                cycle += 1
                delayed_cycle = DELAY_EVERY > 0 and cycle % DELAY_EVERY == 0
                duplicate_cycle = DUPLICATE_EVERY > 0 and cycle % DUPLICATE_EVERY == 0
                measured_at = datetime.now(timezone.utc)
                if delayed_cycle:
                    measured_at -= timedelta(seconds=DELAY_SECONDS)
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
                    encoded_payload = json.dumps(payload)
                    client.publish(topic, encoded_payload, qos=1)
                    if duplicate_cycle:
                        client.publish(topic, encoded_payload, qos=1)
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
