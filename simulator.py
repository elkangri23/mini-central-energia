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

from config_utils import (
    bounded_env_float,
    bounded_env_int,
    finite_env_float,
    integer_env,
    reject_duplicate_json_keys,
    timezone_env,
)
import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion


MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = integer_env("MQTT_PORT", "1883")
if not 1 <= MQTT_PORT <= 65535:
    raise ValueError("MQTT_PORT debe estar entre 1 y 65535")


SIMULATOR_INTERVAL_SECONDS = finite_env_float("SIMULATOR_INTERVAL_SECONDS", "3")
if not 1 <= SIMULATOR_INTERVAL_SECONDS <= 86400:
    raise ValueError("SIMULATOR_INTERVAL_SECONDS debe estar entre 1 y 86400 segundos")
INTERVAL = SIMULATOR_INTERVAL_SECONDS
BATTERY_CAPACITY_KWH = bounded_env_float("BATTERY_CAPACITY_KWH", "15", 0.1, 1000)
BATTERY_CHARGE_EFFICIENCY = bounded_env_float("BATTERY_CHARGE_EFFICIENCY", "0.95", 0.1, 1)
BATTERY_DISCHARGE_EFFICIENCY = bounded_env_float("BATTERY_DISCHARGE_EFFICIENCY", "0.95", 0.1, 1)
BATTERY_MIN_SOC_PERCENT = bounded_env_float("BATTERY_MIN_SOC_PERCENT", "8", 0, 99)
BATTERY_MAX_SOC_PERCENT = bounded_env_float("BATTERY_MAX_SOC_PERCENT", "95", 1, 100)
if BATTERY_MIN_SOC_PERCENT >= BATTERY_MAX_SOC_PERCENT:
    raise ValueError("BATTERY_MIN_SOC_PERCENT debe ser menor que BATTERY_MAX_SOC_PERCENT")
DUPLICATE_EVERY = bounded_env_int("SIMULATOR_DUPLICATE_EVERY", "0", 0, 10000)
DROP_EVERY = bounded_env_int("SIMULATOR_DROP_EVERY", "0", 0, 10000)
DELAY_EVERY = bounded_env_int("SIMULATOR_DELAY_EVERY", "0", 0, 10000)
DELAY_SECONDS = bounded_env_float("SIMULATOR_DELAY_SECONDS", "8", 0, 300)
INVALID_EVERY = bounded_env_int("SIMULATOR_INVALID_EVERY", "0", 0, 10000)
INVALID_KIND = os.getenv("SIMULATOR_INVALID_KIND", "unit")
if INVALID_KIND not in ("unit", "range"):
    raise ValueError("SIMULATOR_INVALID_KIND debe ser 'unit' o 'range'")
SIMULATOR_TIMEZONE = timezone_env("SIMULATOR_TIMEZONE", "Europe/Madrid")
SIMULATOR_LATITUDE = bounded_env_float("SIMULATOR_LATITUDE", "40.4168", -90, 90)
SIMULATOR_LONGITUDE = bounded_env_float("SIMULATOR_LONGITUDE", "-3.7038", -180, 180)
SIMULATOR_SOLAR_PEAK_KW = bounded_env_float("SIMULATOR_SOLAR_PEAK_KW", "5.2", 0, 30)
SIMULATOR_CONSUMPTION_SCALE = bounded_env_float("SIMULATOR_CONSUMPTION_SCALE", "1.0", 0.1, 10)
SIMULATOR_INITIAL_BATTERY_PERCENT = bounded_env_float("SIMULATOR_INITIAL_BATTERY_PERCENT", "64", 0, 100)
STATE_PATH = Path(os.getenv("SIMULATOR_STATE_PATH", "data/simulator-state.json"))
cloud_cover_level = 0.82
household_variation = 0.0
CONTROL_TOPIC = "energy/control/simulator"
STATUS_TOPIC = "energy/status/simulator"


PRESENCE_INTERVAL_SECONDS = 10.0
MAX_CONTROL_PAYLOAD_BYTES = 4096
presence_publish_lock = threading.Lock()
presence_publish_failed = False
subscription_lock = threading.Lock()
pending_subscriptions = {}
control_subscription_state = "desconocida"
TOPICS = {
    "production": ("energy/production", "kW"),
    "consumption": ("energy/consumption", "kW"),
    "battery": ("energy/battery", "%"),
}
connected = False
shutdown_requested = threading.Event()
connection_notice_lock = threading.Lock()
last_connection_notice = None
control_lock = threading.Lock()
control = {
    "paused": False,
    "battery_capacity_kwh": BATTERY_CAPACITY_KWH,
    "battery_charge_efficiency": BATTERY_CHARGE_EFFICIENCY,
    "battery_discharge_efficiency": BATTERY_DISCHARGE_EFFICIENCY,
    "battery_min_soc_percent": BATTERY_MIN_SOC_PERCENT,
    "battery_max_soc_percent": BATTERY_MAX_SOC_PERCENT,
    "duplicate_every": DUPLICATE_EVERY,
    "drop_every": DROP_EVERY,
    "delay_every": DELAY_EVERY,
    "delay_seconds": DELAY_SECONDS,
    "invalid_every": INVALID_EVERY,
    "invalid_kind": INVALID_KIND,
    "solar_peak_kw": SIMULATOR_SOLAR_PEAK_KW,
    "consumption_scale": SIMULATOR_CONSUMPTION_SCALE,
    "latitude": SIMULATOR_LATITUDE,
    "longitude": SIMULATOR_LONGITUDE,
}


def publish_presence(client, online: bool):
    global presence_publish_failed
    with subscription_lock:
        subscription_state = control_subscription_state
    payload = {
        "online": online,
        "control_subscription": subscription_state,
        "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
    }
    info = client.publish(STATUS_TOPIC, json.dumps(payload), qos=1, retain=True)
    failed = info.rc != mqtt.MQTT_ERR_SUCCESS
    with presence_publish_lock:
        if failed and not presence_publish_failed:
            print(f"Simulador: no se pudo encolar el estado de conexión ({info.rc})", flush=True)
        elif not failed and presence_publish_failed:
            print("Simulador: publicación del estado de conexión recuperada", flush=True)
        presence_publish_failed = failed
    return info


def log_mqtt_connection_state(state: str, message: str) -> None:
    global last_connection_notice
    with connection_notice_lock:
        if state == last_connection_notice:
            return
        last_connection_notice = state
    print(message, flush=True)


def presence_heartbeat(client) -> None:
    while not shutdown_requested.wait(PRESENCE_INTERVAL_SECONDS):
        if connected:
            publish_presence(client, True)


def subscribe_control_topic(client) -> None:
    global control_subscription_state
    with subscription_lock:
        control_subscription_state = "pendiente"
    result, message_id = client.subscribe(CONTROL_TOPIC, qos=1)
    if result != mqtt.MQTT_ERR_SUCCESS:
        with subscription_lock:
            control_subscription_state = "error"
        print(f"Simulador: no se pudo solicitar la suscripción a los controles ({result})", flush=True)
        return
    with subscription_lock:
        pending_subscriptions[message_id] = CONTROL_TOPIC


def on_subscribe(client, userdata, message_id, reason_codes, properties) -> None:
    global control_subscription_state
    with subscription_lock:
        topic = pending_subscriptions.pop(message_id, None)
    if topic is None:
        return
    failures = [str(reason) for reason in reason_codes if reason.is_failure]
    with subscription_lock:
        control_subscription_state = "rechazada" if failures else "aceptada"
    if failures:
        print(f"Simulador: el broker rechazó la suscripción a {topic} ({', '.join(failures)})", flush=True)
    if connected:
        publish_presence(client, True)


def on_connect(client, userdata, flags, reason_code, properties) -> None:
    global connected
    connected = not reason_code.is_failure
    log_mqtt_connection_state(
        "conectado" if connected else "desconectado",
        "Simulador: conectado al broker" if connected else f"Simulador: conexión rechazada ({reason_code})",
    )
    if connected:
        subscribe_control_topic(client)
        publish_presence(client, True)


def on_message(client, userdata, message) -> None:
    if message.topic != CONTROL_TOPIC:
        return
    try:
        if len(message.payload) > MAX_CONTROL_PAYLOAD_BYTES:
            raise ValueError(f"el mensaje supera el límite de {MAX_CONTROL_PAYLOAD_BYTES} bytes")
        payload = json.loads(message.payload.decode("utf-8"), object_pairs_hook=reject_duplicate_json_keys)
        if not isinstance(payload, dict):
            raise ValueError("la configuración debe ser un objeto")
        paused = payload.get("paused")
        battery_capacity_kwh = payload.get("battery_capacity_kwh", control["battery_capacity_kwh"])
        battery_charge_efficiency = payload.get("battery_charge_efficiency", control["battery_charge_efficiency"])
        battery_discharge_efficiency = payload.get("battery_discharge_efficiency", control["battery_discharge_efficiency"])
        battery_min_soc_percent = payload.get("battery_min_soc_percent", control["battery_min_soc_percent"])
        battery_max_soc_percent = payload.get("battery_max_soc_percent", control["battery_max_soc_percent"])
        duplicate_every = payload.get("duplicate_every")
        drop_every = payload.get("drop_every", control["drop_every"])
        delay_every = payload.get("delay_every")
        delay_seconds = payload.get("delay_seconds")
        invalid_every = payload.get("invalid_every", control["invalid_every"])
        invalid_kind = payload.get("invalid_kind", control["invalid_kind"])
        solar_peak_kw = payload.get("solar_peak_kw", control["solar_peak_kw"])
        consumption_scale = payload.get("consumption_scale", control["consumption_scale"])
        latitude = payload.get("latitude", control["latitude"])
        longitude = payload.get("longitude", control["longitude"])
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
        if isinstance(drop_every, bool) or not isinstance(drop_every, int) or not 0 <= drop_every <= 10000:
            raise ValueError("drop_every fuera de rango")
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
        if isinstance(longitude, bool) or not isinstance(longitude, (int, float)) or not math.isfinite(longitude) or not -180 <= longitude <= 180:
            raise ValueError("longitude fuera de rango")
        with control_lock:
            control.update({
                "paused": paused,
                "battery_capacity_kwh": float(battery_capacity_kwh),
                "battery_charge_efficiency": float(battery_charge_efficiency),
                "battery_discharge_efficiency": float(battery_discharge_efficiency),
                "battery_min_soc_percent": float(battery_min_soc_percent),
                "battery_max_soc_percent": float(battery_max_soc_percent),
                "duplicate_every": duplicate_every,
                "drop_every": drop_every,
                "delay_every": delay_every,
                "delay_seconds": float(delay_seconds),
                "invalid_every": invalid_every,
                "invalid_kind": invalid_kind,
                "solar_peak_kw": float(solar_peak_kw),
                "consumption_scale": float(consumption_scale),
                "latitude": float(latitude),
                "longitude": float(longitude),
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
    with subscription_lock:
        pending_subscriptions.clear()
    log_mqtt_connection_state("desconectado", "Simulador: conexión interrumpida; esperando reconexión")


def make_readings(
    battery: float,
    solar_peak_kw: float = SIMULATOR_SOLAR_PEAK_KW,
    consumption_scale: float = SIMULATOR_CONSUMPTION_SCALE,
    latitude_degrees: float = SIMULATOR_LATITUDE,
    longitude_degrees: float = SIMULATOR_LONGITUDE,
    battery_capacity_kwh: float = BATTERY_CAPACITY_KWH,
    battery_charge_efficiency: float = BATTERY_CHARGE_EFFICIENCY,
    battery_discharge_efficiency: float = BATTERY_DISCHARGE_EFFICIENCY,
    battery_min_soc_percent: float = BATTERY_MIN_SOC_PERCENT,
    battery_max_soc_percent: float = BATTERY_MAX_SOC_PERCENT,
    elapsed_seconds: float = INTERVAL,
) -> tuple[dict[str, float], float]:
    global cloud_cover_level, household_variation
    now = datetime.now(SIMULATOR_TIMEZONE)
    hour = now.hour + now.minute / 60 + now.second / 3600
    day_of_year = now.timetuple().tm_yday
    days_in_year = datetime(now.year, 12, 31).timetuple().tm_yday
    latitude = math.radians(latitude_degrees)
    declination = math.radians(23.44) * math.sin(2 * math.pi * (284 + day_of_year) / days_in_year)
    day_angle = 2 * math.pi * (day_of_year - 81) / days_in_year
    equation_of_time_minutes = (
        9.87 * math.sin(2 * day_angle)
        - 7.53 * math.cos(day_angle)
        - 1.5 * math.sin(day_angle)
    )
    daylight_saving = now.dst() or timedelta(0)
    standard_offset = (now.utcoffset() or timedelta(0)) - daylight_saving
    standard_meridian = standard_offset.total_seconds() / 240
    solar_noon = 12 + daylight_saving.total_seconds() / 3600 - (
        equation_of_time_minutes + 4 * (longitude_degrees - standard_meridian)
    ) / 60
    hour_angle = math.radians((hour - solar_noon) * 15)
    solar_elevation = (
        math.sin(latitude) * math.sin(declination)
        + math.cos(latitude) * math.cos(declination) * math.cos(hour_angle)
    )
    daylight = min(1.0, max(0.0, solar_elevation))
    cloud_elapsed = min(300.0, max(0.0, elapsed_seconds))
    cloud_cover_level = min(1.0, max(
        0.4,
        cloud_cover_level
        + (0.82 - cloud_cover_level) * cloud_elapsed / 300
        + random.gauss(0, 0.035 * math.sqrt(cloud_elapsed / 60)),
    ))
    load_elapsed = min(300.0, max(0.0, elapsed_seconds))
    load_decay = math.exp(-load_elapsed / 90)
    household_variation = min(0.2, max(
        -0.2,
        load_decay * household_variation
        + random.gauss(0, 0.07 * math.sqrt(1 - load_decay**2)),
    ))
    production = min(
        solar_peak_kw,
        max(0.0, solar_peak_kw * daylight * (cloud_cover_level + random.uniform(-0.015, 0.015))),
    )
    weekend = now.weekday() >= 5
    morning_center = 9 if weekend else 8
    morning_amplitude = 0.5 if weekend else 0.65
    evening_center = 20.5 if weekend else 20
    evening_amplitude = 1.1 if weekend else 1.15
    morning_peak = math.exp(-((hour - morning_center) / 1.8) ** 2)
    evening_peak = math.exp(-((hour - evening_center) / 2.2) ** 2)
    household_load = 0.58 + morning_amplitude * morning_peak + evening_amplitude * evening_peak + household_variation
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
        state = json.loads(
            STATE_PATH.read_text(encoding="utf-8"),
            object_pairs_hook=reject_duplicate_json_keys,
        )
        if not isinstance(state, dict):
            raise ValueError("el archivo de estado no contiene un objeto")
        battery = state.get("battery_percent")
        if isinstance(battery, bool) or not isinstance(battery, (int, float)) or not math.isfinite(battery):
            raise ValueError("battery_percent no es un número finito")
        return min(100.0, max(0.0, float(battery)))
    except FileNotFoundError:
        print(f"Simulador: sin estado previo; batería inicial al {SIMULATOR_INITIAL_BATTERY_PERCENT:g} %", flush=True)
    except (OSError, json.JSONDecodeError, RecursionError, TypeError, ValueError, OverflowError) as error:
        print(
            f"Simulador: no se pudo leer el estado ({error}); batería inicial al {SIMULATOR_INITIAL_BATTERY_PERCENT:g} %",
            flush=True,
        )
    return SIMULATOR_INITIAL_BATTERY_PERCENT


def save_battery_state(battery: float) -> None:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = STATE_PATH.with_name(f"{STATE_PATH.name}.tmp")
    state = {
        "battery_percent": round(battery, 3),
        "saved_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
    }
    with temporary_path.open("w", encoding="utf-8") as state_file:
        state_file.write(json.dumps(state))
        state_file.flush()
        os.fsync(state_file.fileno())
    os.replace(temporary_path, STATE_PATH)
    if os.name == "posix":
        directory_fd = os.open(STATE_PATH.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)


def handle_termination_signal(_signum, _frame) -> None:
    shutdown_requested.set()


def main() -> None:
    global connected
    client = mqtt.Client(CallbackAPIVersion.VERSION2, client_id="central-energia-simulator")
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.on_subscribe = on_subscribe
    client.will_set(STATUS_TOPIC, json.dumps({"online": False}), qos=1, retain=True)
    signal.signal(signal.SIGTERM, handle_termination_signal)
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    heartbeat_thread = threading.Thread(target=presence_heartbeat, args=(client,), daemon=True)
    heartbeat_thread.start()
    battery = load_battery_state()
    cycle = 0
    last_sample_monotonic = None
    battery_state_write_failed = False
    last_publish_failures = ()
    last_drop_cycle = False
    try:
        while not shutdown_requested.is_set():
            settings = get_control()
            if connected and not settings["paused"]:
                cycle += 1
                delayed_cycle = settings["delay_every"] > 0 and cycle % settings["delay_every"] == 0
                duplicate_cycle = settings["duplicate_every"] > 0 and cycle % settings["duplicate_every"] == 0
                drop_cycle = settings["drop_every"] > 0 and cycle % settings["drop_every"] == 0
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
                    settings["longitude"],
                    settings["battery_capacity_kwh"],
                    settings["battery_charge_efficiency"],
                    settings["battery_discharge_efficiency"],
                    settings["battery_min_soc_percent"],
                    settings["battery_max_soc_percent"],
                    elapsed_seconds,
                )
                publish_failures = []
                if drop_cycle and not last_drop_cycle:
                    print("Simulador: omitiendo publicaciones según el intervalo configurado", flush=True)
                elif last_drop_cycle and not drop_cycle:
                    print("Simulador: publicaciones reanudadas", flush=True)
                last_drop_cycle = drop_cycle
                if not drop_cycle:
                    for metric, value in readings.items():
                        topic, unit = TOPICS[metric]
                        payload = {
                            "event_id": str(uuid.uuid4()),
                            "timestamp": timestamp,
                            "source": "simulator-1",
                            "value": value,
                            "unit": unit,
                        }
                        if metric == "battery":
                            payload["battery_capacity_kwh"] = settings["battery_capacity_kwh"]
                        if metric == "production" and invalid_cycle:
                            if settings["invalid_kind"] == "unit":
                                payload["unit"] = "W"
                            else:
                                payload["value"] = -1
                        encoded_payload = json.dumps(payload)
                        publish_info = client.publish(topic, encoded_payload, qos=1)
                        if publish_info.rc != mqtt.MQTT_ERR_SUCCESS:
                            publish_failures.append(metric)
                        if duplicate_cycle:
                            duplicate_info = client.publish(topic, encoded_payload, qos=1)
                            if duplicate_info.rc != mqtt.MQTT_ERR_SUCCESS and metric not in publish_failures:
                                publish_failures.append(metric)
                current_publish_failures = tuple(publish_failures)
                if not drop_cycle and current_publish_failures and current_publish_failures != last_publish_failures:
                    metric_labels = {
                        "production": "producción",
                        "consumption": "consumo",
                        "battery": "batería",
                    }
                    print(
                        "Simulador: no se pudieron encolar lecturas MQTT de "
                        f"{', '.join(metric_labels[metric] for metric in current_publish_failures)}",
                        flush=True,
                    )
                elif not drop_cycle and last_publish_failures and not current_publish_failures:
                    print("Simulador: publicación de lecturas MQTT recuperada", flush=True)
                if not drop_cycle:
                    last_publish_failures = current_publish_failures
                try:
                    save_battery_state(battery)
                    if battery_state_write_failed:
                        print("Simulador: persistencia del estado de batería recuperada", flush=True)
                    battery_state_write_failed = False
                except OSError as error:
                    if not battery_state_write_failed:
                        print(f"Simulador: no se pudo guardar el estado de batería; continúa en memoria ({error})", flush=True)
                    battery_state_write_failed = True
                publication_note = " · ciclo omitido; no se publicaron lecturas" if drop_cycle else ""
                print(
                    f"Producción {readings['production']} kW · consumo {readings['consumption']} kW · batería {readings['battery']} %{publication_note}",
                    flush=True,
                )
            else:
                last_sample_monotonic = None
            if shutdown_requested.wait(INTERVAL):
                break
    except KeyboardInterrupt:
        pass
    finally:
        shutdown_requested.set()
        heartbeat_thread.join()
        if connected:
            presence_info = publish_presence(client, False)
            if presence_info.rc == mqtt.MQTT_ERR_SUCCESS:
                try:
                    presence_info.wait_for_publish(timeout=2)
                except (RuntimeError, ValueError) as error:
                    print(f"Simulador: no se pudo confirmar la desconexión MQTT ({error})", flush=True)
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
