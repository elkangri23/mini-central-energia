"""Publishes plausible solar production, household demand, and battery readings."""

from __future__ import annotations

import json
import math
import os
import random
import signal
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
if not 1 <= MQTT_PORT <= 65535:
    raise ValueError("MQTT_PORT debe estar entre 1 y 65535")
SIMULATOR_INTERVAL_SECONDS = float(os.getenv("SIMULATOR_INTERVAL_SECONDS", "3"))
if not math.isfinite(SIMULATOR_INTERVAL_SECONDS):
    raise ValueError("SIMULATOR_INTERVAL_SECONDS debe ser un valor finito")
INTERVAL = max(1.0, SIMULATOR_INTERVAL_SECONDS)
BATTERY_CAPACITY_KWH = min(1000.0, max(0.1, float(os.getenv("BATTERY_CAPACITY_KWH", "15"))))
BATTERY_CHARGE_EFFICIENCY = min(1.0, max(0.1, float(os.getenv("BATTERY_CHARGE_EFFICIENCY", "0.95"))))
BATTERY_DISCHARGE_EFFICIENCY = min(1.0, max(0.1, float(os.getenv("BATTERY_DISCHARGE_EFFICIENCY", "0.95"))))
BATTERY_MIN_SOC_PERCENT = min(99.0, max(0.0, float(os.getenv("BATTERY_MIN_SOC_PERCENT", "8"))))
BATTERY_MAX_SOC_PERCENT = min(100.0, max(1.0, float(os.getenv("BATTERY_MAX_SOC_PERCENT", "95"))))
if BATTERY_MIN_SOC_PERCENT >= BATTERY_MAX_SOC_PERCENT:
    raise ValueError("BATTERY_MIN_SOC_PERCENT debe ser menor que BATTERY_MAX_SOC_PERCENT")
DUPLICATE_EVERY = min(10000, max(0, int(os.getenv("SIMULATOR_DUPLICATE_EVERY", "0"))))
DELAY_EVERY = min(10000, max(0, int(os.getenv("SIMULATOR_DELAY_EVERY", "0"))))
DELAY_SECONDS = min(300.0, max(0.0, float(os.getenv("SIMULATOR_DELAY_SECONDS", "8"))))
INVALID_EVERY = min(10000, max(0, int(os.getenv("SIMULATOR_INVALID_EVERY", "0"))))
INVALID_KIND = os.getenv("SIMULATOR_INVALID_KIND", "unit")
if INVALID_KIND not in ("unit", "range"):
    raise ValueError("SIMULATOR_INVALID_KIND debe ser 'unit' o 'range'")
SIMULATOR_TIMEZONE = ZoneInfo(os.getenv("SIMULATOR_TIMEZONE", "Europe/Madrid"))
SIMULATOR_LATITUDE = min(90.0, max(-90.0, float(os.getenv("SIMULATOR_LATITUDE", "40.4168"))))
SIMULATOR_SOLAR_PEAK_KW = min(30.0, max(0.0, float(os.getenv("SIMULATOR_SOLAR_PEAK_KW", "5.2"))))
SIMULATOR_CONSUMPTION_SCALE = min(10.0, max(0.1, float(os.getenv("SIMULATOR_CONSUMPTION_SCALE", "1.0"))))
STATE_PATH = Path(os.getenv("SIMULATOR_STATE_PATH", "data/simulator-state.json"))
CONTROL_TOPIC = "energy/control/simulator"
TOPICS = {
    "production": ("energy/production", "kW"),
    "consumption": ("energy/consumption", "kW"),
    "battery": ("energy/battery", "%"),
}
connected = False
shutdown_requested = threading.Event()
control_lock = threading.Lock()
control = {
    "paused": False,
    "battery_capacity_kwh": BATTERY_CAPACITY_KWH,
    "battery_charge_efficiency": BATTERY_CHARGE_EFFICIENCY,
    "battery_discharge_efficiency": BATTERY_DISCHARGE_EFFICIENCY,
    "battery_min_soc_percent": BATTERY_MIN_SOC_PERCENT,
    "battery_max_soc_percent": BATTERY_MAX_SOC_PERCENT,
    "duplicate_every": DUPLICATE_EVERY,
    "delay_every": DELAY_EVERY,
    "delay_seconds": DELAY_SECONDS,
    "invalid_every": INVALID_EVERY,
    "invalid_kind": INVALID_KIND,
    "solar_peak_kw": SIMULATOR_SOLAR_PEAK_KW,
    "consumption_scale": SIMULATOR_CONSUMPTION_SCALE,
    "latitude": SIMULATOR_LATITUDE,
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
        battery_capacity_kwh = payload.get("battery_capacity_kwh", control["battery_capacity_kwh"])
        battery_charge_efficiency = payload.get("battery_charge_efficiency", control["battery_charge_efficiency"])
        battery_discharge_efficiency = payload.get("battery_discharge_efficiency", control["battery_discharge_efficiency"])
        battery_min_soc_percent = payload.get("battery_min_soc_percent", control["battery_min_soc_percent"])
        battery_max_soc_percent = payload.get("battery_max_soc_percent", control["battery_max_soc_percent"])
        duplicate_every = payload.get("duplicate_every")
        delay_every = payload.get("delay_every")
        delay_seconds = payload.get("delay_seconds")
        invalid_every = payload.get("invalid_every", control["invalid_every"])
        invalid_kind = payload.get("invalid_kind", control["invalid_kind"])
        solar_peak_kw = payload.get("solar_peak_kw", control["solar_peak_kw"])
        consumption_scale = payload.get("consumption_scale", control["consumption_scale"])
        latitude = payload.get("latitude", control["latitude"])
        if not isinstance(paused, bool):
            raise ValueError("paused no es booleano")
        if isinstance(battery_capacity_kwh, bool) or not isinstance(battery_capacity_kwh, (int, float)) or not math.isfinite(battery_capacity_kwh) or not 0.1 <= battery_capacity_kwh <= 1000:
            raise ValueError("battery_capacity_kwh fuera de rango")
        if isinstance(battery_charge_efficiency, bool) or not isinstance(battery_charge_efficiency, (int, float)) or not math.isfinite(battery_charge_efficiency) or not 0.1 <= battery_charge_efficiency <= 1:
            raise ValueError("battery_charge_efficiency fuera de rango")
        if isinstance(battery_discharge_efficiency, bool) or not isinstance(battery_discharge_efficiency, (int, float)) or not math.isfinite(battery_discharge_efficiency) or not 0.1 <= battery_discharge_efficiency <= 1:
            raise ValueError("battery_discharge_efficiency fuera de rango")
        if isinstance(battery_min_soc_percent, bool) or not isinstance(battery_min_soc_percent, (int, float)) or not math.isfinite(battery_min_soc_percent) or not 0 <= battery_min_soc_percent <= 99:
            raise ValueError("battery_min_soc_percent fuera de rango")
        if isinstance(battery_max_soc_percent, bool) or not isinstance(battery_max_soc_percent, (int, float)) or not math.isfinite(battery_max_soc_percent) or not 1 <= battery_max_soc_percent <= 100:
            raise ValueError("battery_max_soc_percent fuera de rango")
        if battery_min_soc_percent >= battery_max_soc_percent:
            raise ValueError("battery_min_soc_percent debe ser menor que battery_max_soc_percent")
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
        if isinstance(solar_peak_kw, bool) or not isinstance(solar_peak_kw, (int, float)) or not math.isfinite(solar_peak_kw) or not 0 <= solar_peak_kw <= 30:
            raise ValueError("solar_peak_kw fuera de rango")
        if isinstance(consumption_scale, bool) or not isinstance(consumption_scale, (int, float)) or not math.isfinite(consumption_scale) or not 0.1 <= consumption_scale <= 10:
            raise ValueError("consumption_scale fuera de rango")
        if isinstance(latitude, bool) or not isinstance(latitude, (int, float)) or not math.isfinite(latitude) or not -90 <= latitude <= 90:
            raise ValueError("latitude fuera de rango")
        with control_lock:
            control.update({
                "paused": paused,
                "battery_capacity_kwh": float(battery_capacity_kwh),
                "battery_charge_efficiency": float(battery_charge_efficiency),
                "battery_discharge_efficiency": float(battery_discharge_efficiency),
                "battery_min_soc_percent": float(battery_min_soc_percent),
                "battery_max_soc_percent": float(battery_max_soc_percent),
                "duplicate_every": duplicate_every,
                "delay_every": delay_every,
                "delay_seconds": float(delay_seconds),
                "invalid_every": invalid_every,
                "invalid_kind": invalid_kind,
                "solar_peak_kw": float(solar_peak_kw),
                "consumption_scale": float(consumption_scale),
                "latitude": float(latitude),
            })
        print(f"Simulador: configuración actualizada {control}", flush=True)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, TypeError, ValueError, OverflowError) as error:
        print(f"Simulador: configuración descartada ({error})", flush=True)


def get_control() -> dict:
    with control_lock:
        return dict(control)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties) -> None:
    global connected
    connected = False
    print("Simulador: conexión interrumpida; esperando reconexión", flush=True)


def make_readings(
    battery: float,
    solar_peak_kw: float = SIMULATOR_SOLAR_PEAK_KW,
    consumption_scale: float = SIMULATOR_CONSUMPTION_SCALE,
    latitude_degrees: float = SIMULATOR_LATITUDE,
    battery_capacity_kwh: float = BATTERY_CAPACITY_KWH,
    battery_charge_efficiency: float = BATTERY_CHARGE_EFFICIENCY,
    battery_discharge_efficiency: float = BATTERY_DISCHARGE_EFFICIENCY,
    battery_min_soc_percent: float = BATTERY_MIN_SOC_PERCENT,
    battery_max_soc_percent: float = BATTERY_MAX_SOC_PERCENT,
    elapsed_seconds: float = INTERVAL,
) -> tuple[dict[str, float], float]:
    now = datetime.now(SIMULATOR_TIMEZONE)
    hour = now.hour + now.minute / 60 + now.second / 3600
    day_of_year = now.timetuple().tm_yday
    latitude = math.radians(latitude_degrees)
    declination = math.radians(23.44) * math.sin(2 * math.pi * (284 + day_of_year) / 365)
    cosine_hour_angle = -math.tan(latitude) * math.tan(declination)
    if cosine_hour_angle >= 1:
        daylight = 0.0
    else:
        daylight_hours = 24.0 if cosine_hour_angle <= -1 else 2 * math.degrees(math.acos(cosine_hour_angle)) / 15
        solar_noon = 12.5 + (1.0 if now.dst() and now.dst().total_seconds() else 0.0)
        sunrise = solar_noon - daylight_hours / 2
        daylight = max(0.0, math.sin(math.pi * (hour - sunrise) / daylight_hours)) if sunrise < hour < sunrise + daylight_hours else 0.0
    summer_solstice_day = 172 if latitude_degrees >= 0 else 355
    seasonal_irradiance = 0.25 + 0.75 * (0.5 + 0.5 * math.cos(2 * math.pi * (day_of_year - summer_solstice_day) / 365))
    cloud_cover = random.uniform(0.62, 1.0)
    production = min(
        solar_peak_kw,
        max(0.0, solar_peak_kw * daylight * (seasonal_irradiance * cloud_cover + random.uniform(-0.015, 0.015))),
    )
    morning_peak = math.exp(-((hour - 8) / 1.8) ** 2)
    evening_peak = math.exp(-((hour - 20) / 2.2) ** 2)
    household_load = 0.58 + 0.65 * morning_peak + 1.15 * evening_peak + random.uniform(-0.12, 0.12)
    consumption = min(30.0, max(0.1, household_load * consumption_scale))
    net_energy_kwh = (production - consumption) * elapsed_seconds / 3600
    battery_change = (
        net_energy_kwh * battery_charge_efficiency
        if net_energy_kwh >= 0
        else net_energy_kwh / battery_discharge_efficiency
    )
    battery = min(battery_max_soc_percent, max(battery_min_soc_percent, battery + battery_change / battery_capacity_kwh * 100))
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
        return min(100.0, max(0.0, float(battery)))
    except FileNotFoundError:
        print("Simulador: sin estado previo; batería inicial al 64 %", flush=True)
    except (OSError, json.JSONDecodeError, RecursionError, TypeError, ValueError, OverflowError) as error:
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


def handle_termination_signal(_signum, _frame) -> None:
    shutdown_requested.set()


def main() -> None:
    global connected
    client = mqtt.Client(CallbackAPIVersion.VERSION2, client_id="central-energia-simulator")
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    signal.signal(signal.SIGTERM, handle_termination_signal)
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    battery = load_battery_state()
    cycle = 0
    last_sample_monotonic = None
    try:
        while not shutdown_requested.is_set():
            settings = get_control()
            if connected and not settings["paused"]:
                cycle += 1
                delayed_cycle = settings["delay_every"] > 0 and cycle % settings["delay_every"] == 0
                duplicate_cycle = settings["duplicate_every"] > 0 and cycle % settings["duplicate_every"] == 0
                invalid_cycle = settings["invalid_every"] > 0 and cycle % settings["invalid_every"] == 0
                sample_monotonic = time.monotonic()
                elapsed_seconds = INTERVAL if last_sample_monotonic is None else max(
                    0.0, sample_monotonic - last_sample_monotonic
                )
                last_sample_monotonic = sample_monotonic
                measured_at = datetime.now(timezone.utc)
                if delayed_cycle:
                    measured_at -= timedelta(seconds=settings["delay_seconds"])
                timestamp = measured_at.isoformat(timespec="milliseconds").replace("+00:00", "Z")
                readings, battery = make_readings(
                    battery,
                    settings["solar_peak_kw"],
                    settings["consumption_scale"],
                    settings["latitude"],
                    settings["battery_capacity_kwh"],
                    settings["battery_charge_efficiency"],
                    settings["battery_discharge_efficiency"],
                    settings["battery_min_soc_percent"],
                    settings["battery_max_soc_percent"],
                    elapsed_seconds,
                )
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
            else:
                last_sample_monotonic = None
            if shutdown_requested.wait(INTERVAL):
                break
    except KeyboardInterrupt:
        pass
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
