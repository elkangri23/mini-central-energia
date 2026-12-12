"""MQTT ingestion, SQLite history, and a small read-only HTTP API."""

from __future__ import annotations

import csv
import io
import json
import math
import os
import signal
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import ParseResult, parse_qs, urlparse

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


PROCESS_STARTED_AT = datetime.now(timezone.utc)


def process_lifetime_payload(now: datetime | None = None) -> dict:
    current_time = now or datetime.now(timezone.utc)
    return {
        "ingestor_started_at": PROCESS_STARTED_AT.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "ingestor_uptime_seconds": round(max(0.0, (current_time - PROCESS_STARTED_AT).total_seconds()), 1),
    }


BASE_DIR = Path(__file__).resolve().parent
DATABASE_PATH = Path(os.getenv("DATABASE_PATH", str(BASE_DIR / "data" / "energy.db")))
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = integer_env("MQTT_PORT", "1883")
if not 1 <= MQTT_PORT <= 65535:
    raise ValueError("MQTT_PORT debe estar entre 1 y 65535")
HTTP_PORT = integer_env("HTTP_PORT", "8000")
if not 1 <= HTTP_PORT <= 65535:
    raise ValueError("HTTP_PORT debe estar entre 1 y 65535")


def nonnegative_env_seconds(name: str, default: str) -> float:
    value = finite_env_float(name, default)
    if value < 0:
        raise ValueError(f"{name} debe ser un número finito no negativo de segundos")
    return value


STALE_AFTER_SECONDS = integer_env("STALE_AFTER_SECONDS", "20")
if STALE_AFTER_SECONDS <= 0:
    raise ValueError("STALE_AFTER_SECONDS debe ser un entero mayor que cero")
SIMULATOR_PRESENCE_TIMEOUT_SECONDS = bounded_env_int("SIMULATOR_PRESENCE_TIMEOUT_SECONDS", "30", 25, 3600)
DELAYED_AFTER_SECONDS = nonnegative_env_seconds("DELAYED_AFTER_SECONDS", "5")
FUTURE_TOLERANCE_SECONDS = nonnegative_env_seconds("FUTURE_TOLERANCE_SECONDS", "5")
BATTERY_CAPACITY_KWH = bounded_env_float("BATTERY_CAPACITY_KWH", "15", 0.1, 1000)
BATTERY_CHARGE_EFFICIENCY = bounded_env_float("BATTERY_CHARGE_EFFICIENCY", "0.95", 0.1, 1)
BATTERY_DISCHARGE_EFFICIENCY = bounded_env_float("BATTERY_DISCHARGE_EFFICIENCY", "0.95", 0.1, 1)
BATTERY_MIN_SOC_PERCENT = bounded_env_float("BATTERY_MIN_SOC_PERCENT", "8", 0, 99)
BATTERY_MAX_SOC_PERCENT = bounded_env_float("BATTERY_MAX_SOC_PERCENT", "95", 1, 100)
if BATTERY_MIN_SOC_PERCENT >= BATTERY_MAX_SOC_PERCENT:
    raise ValueError("BATTERY_MIN_SOC_PERCENT debe ser menor que BATTERY_MAX_SOC_PERCENT")


def nonnegative_env_rate(name: str, default: str) -> float:
    rate = finite_env_float(name, default)
    if not 0 <= rate <= 10:
        raise ValueError(f"{name} debe estar entre 0 y 10 €/kWh")
    return rate


GRID_IMPORT_PRICE_EUR_KWH = nonnegative_env_rate("GRID_IMPORT_PRICE_EUR_KWH", "0.25")
GRID_EXPORT_PRICE_EUR_KWH = nonnegative_env_rate("GRID_EXPORT_PRICE_EUR_KWH", "0.07")
TARIFF_DEFAULTS = {
    "import_eur_kwh": GRID_IMPORT_PRICE_EUR_KWH,
    "export_eur_kwh": GRID_EXPORT_PRICE_EUR_KWH,
}
TARIFF_SETTINGS = dict(TARIFF_DEFAULTS)
TARIFF_HISTORY = [{"effective_at": "1970-01-01T00:00:00.000Z", **TARIFF_DEFAULTS}]
_tariff_lock = threading.Lock()
ENERGY_WINDOW_HOURS = 24
MAX_ENERGY_GAP_SECONDS = bounded_env_int("MAX_ENERGY_GAP_SECONDS", "120", 1, 3600)
DATA_RETENTION_DAYS = bounded_env_int("DATA_RETENTION_DAYS", "0", 0, 36500)
RETENTION_DELETE_BATCH_SIZE = 10000
RETENTION_BATCH_PAUSE_SECONDS = 0.01
_retention_lock = threading.Lock()
_retention_stats = {
    "last_run_at": None,
    "last_deleted": None,
    "deleted_total": 0,
    "last_success": None,
    "running": False,
    "current_run_deleted": 0,
}
MAX_MQTT_PAYLOAD_BYTES = 4096
ENERGY_TIMEZONE = timezone_env("SIMULATOR_TIMEZONE", "Europe/Madrid")
METRICS = {
    "production": {"label": "Producción solar", "unit": "kW", "topic": "energy/production", "min": 0, "max": 30},
    "consumption": {"label": "Consumo de la vivienda", "unit": "kW", "topic": "energy/consumption", "min": 0, "max": 30},
    "battery": {"label": "Batería", "unit": "%", "topic": "energy/battery", "min": 0, "max": 100},
}
DERIVED_METRICS = {
    "balance": {"label": "Balance producción-consumo", "unit": "kW"},
    "battery_energy": {"label": "Energía almacenada en batería", "unit": "kWh"},
    "grid_import": {"label": "Importación estimada de red", "unit": "kW"},
    "grid_export": {"label": "Excedente estimado a red", "unit": "kW"},
}
HISTORICAL_METRICS = {**METRICS, **DERIVED_METRICS}
SIMULATOR_CONTROL_TOPIC = "energy/control/simulator"
SIMULATOR_STATUS_TOPIC = "energy/status/simulator"
SIMULATOR_CONTROL = {
    "paused": False,
    "battery_capacity_kwh": BATTERY_CAPACITY_KWH,
    "battery_charge_efficiency": BATTERY_CHARGE_EFFICIENCY,
    "battery_discharge_efficiency": BATTERY_DISCHARGE_EFFICIENCY,
    "battery_min_soc_percent": BATTERY_MIN_SOC_PERCENT,
    "battery_max_soc_percent": BATTERY_MAX_SOC_PERCENT,
    "duplicate_every": bounded_env_int("SIMULATOR_DUPLICATE_EVERY", "0", 0, 10000),
    "drop_every": bounded_env_int("SIMULATOR_DROP_EVERY", "0", 0, 10000),
    "delay_every": bounded_env_int("SIMULATOR_DELAY_EVERY", "0", 0, 10000),
    "delay_seconds": bounded_env_float("SIMULATOR_DELAY_SECONDS", "8", 0, 300),
    "invalid_every": bounded_env_int("SIMULATOR_INVALID_EVERY", "0", 0, 10000),
    "invalid_kind": os.getenv("SIMULATOR_INVALID_KIND", "unit"),
    "solar_peak_kw": bounded_env_float("SIMULATOR_SOLAR_PEAK_KW", "5.2", 0, 30),
    "consumption_scale": bounded_env_float("SIMULATOR_CONSUMPTION_SCALE", "1.0", 0.1, 10),
    "latitude": bounded_env_float("SIMULATOR_LATITUDE", "40.4168", -90, 90),
    "longitude": bounded_env_float("SIMULATOR_LONGITUDE", "-3.7038", -180, 180),
}
if SIMULATOR_CONTROL["invalid_kind"] not in ("unit", "range"):
    raise ValueError("SIMULATOR_INVALID_KIND debe ser 'unit' o 'range'")
SIMULATOR_DEFAULT_CONTROL = dict(SIMULATOR_CONTROL)
_simulator_control_lock = threading.Lock()
_simulator_config_update_lock = threading.Lock()
_mqtt_client = None
_mqtt_connected = False
_mqtt_lock = threading.Lock()
_mqtt_connection_notice_lock = threading.Lock()
_mqtt_last_connection_notice = None
_mqtt_subscription_lock = threading.Lock()
_mqtt_pending_subscriptions = {}
_mqtt_subscription_states = {}
_simulator_status_lock = threading.Lock()
_simulator_connected = False
_simulator_last_seen = None
_simulator_status_received_monotonic = None
_simulator_control_subscription_status = "desconocida"


def simulator_presence_snapshot() -> dict:
    with _simulator_status_lock:
        connected = _simulator_connected
        last_seen = _simulator_last_seen
        received_monotonic = _simulator_status_received_monotonic
        control_subscription = _simulator_control_subscription_status
    wall_age = None
    if last_seen is not None:
        wall_age = max(0.0, (datetime.now(timezone.utc) - datetime.fromisoformat(last_seen.replace("Z", "+00:00"))).total_seconds())
    local_age = max(0.0, time.monotonic() - received_monotonic) if received_monotonic is not None else None
    if wall_age is None:
        age = local_age
    elif local_age is None:
        age = wall_age
    else:
        age = max(wall_age, local_age)
    presence_is_current = connected and age is not None and age <= SIMULATOR_PRESENCE_TIMEOUT_SECONDS
    return {
        "simulator_connected": presence_is_current,
        "simulator_last_seen": last_seen,
        "simulator_status_age_seconds": round(age, 1) if age is not None else None,
        "simulator_status_timeout_seconds": SIMULATOR_PRESENCE_TIMEOUT_SECONDS,
        "simulator_control_subscription": control_subscription if presence_is_current else "desconocida",
        "simulator_last_control_subscription": control_subscription,
    }


def current_battery_capacity_kwh() -> float:
    with _simulator_control_lock:
        return SIMULATOR_CONTROL["battery_capacity_kwh"]


class IngestionStats:
    """In-memory counters for the current ingestor process lifetime."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counts = {
            "received": 0,
            "stored": 0,
            "duplicates": 0,
            "invalid": 0,
            "storage_errors": 0,
            "delayed": 0,
            "total_delay_seconds": 0.0,
        }

    def message_received(self) -> None:
        with self._lock:
            self._counts["received"] += 1

    def message_stored(self, delay_seconds: float) -> None:
        self._record_valid_message("stored", delay_seconds)

    def message_duplicated(self, delay_seconds: float) -> None:
        self._record_valid_message("duplicates", delay_seconds)

    def _record_valid_message(self, outcome: str, delay_seconds: float) -> None:
        with self._lock:
            self._counts[outcome] += 1
            self._counts["total_delay_seconds"] += delay_seconds
            if delay_seconds > DELAYED_AFTER_SECONDS:
                self._counts["delayed"] += 1

    def message_invalid(self) -> None:
        with self._lock:
            self._counts["invalid"] += 1

    def storage_error(self) -> None:
        with self._lock:
            self._counts["storage_errors"] += 1

    def snapshot(self) -> dict:
        with self._lock:
            counts = dict(self._counts)
        valid = counts["stored"] + counts["duplicates"]
        counts["average_delay_seconds"] = round(counts["total_delay_seconds"] / valid, 2) if valid else None
        del counts["total_delay_seconds"]
        counts["delayed_after_seconds"] = DELAYED_AFTER_SECONDS
        return counts


INGESTION_STATS = IngestionStats()


def connect_database() -> sqlite3.Connection:
    DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(DATABASE_PATH, timeout=10)
    connection.row_factory = sqlite3.Row
    return connection


@contextmanager
def database_connection() -> Iterator[sqlite3.Connection]:
    connection = connect_database()
    try:
        with connection:
            yield connection
    finally:
        connection.close()


def sqlite_file_size(path: Path) -> int | None:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0
    except OSError as error:
        print(f"HTTP: no se pudo consultar el tamaño de un archivo SQLite ({error})", flush=True)
        return None


def initialize_database() -> None:
    with database_connection() as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute(
            """CREATE TABLE IF NOT EXISTS readings (
                event_id TEXT PRIMARY KEY,
                metric TEXT NOT NULL,
                value REAL NOT NULL,
                unit TEXT NOT NULL,
                source TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                received_at TEXT NOT NULL,
                battery_capacity_kwh REAL
            )"""
        )
        reading_columns = {
            row["name"] for row in connection.execute("PRAGMA table_info(readings)")
        }
        if "battery_capacity_kwh" not in reading_columns:
            connection.execute("ALTER TABLE readings ADD COLUMN battery_capacity_kwh REAL")
        connection.execute(
            "CREATE INDEX IF NOT EXISTS idx_readings_metric_time ON readings(metric, timestamp)"
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS app_settings (
                setting_key TEXT PRIMARY KEY,
                setting_value TEXT NOT NULL
            )"""
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS tariff_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                effective_at TEXT NOT NULL,
                import_eur_kwh REAL NOT NULL,
                export_eur_kwh REAL NOT NULL
            )"""
        )
        connection.execute(
            "CREATE INDEX IF NOT EXISTS idx_tariff_history_effective ON tariff_history(effective_at, id)"
        )
        saved = connection.execute(
            "SELECT setting_value FROM app_settings WHERE setting_key = 'simulator_control'"
        ).fetchone()
        saved_tariff = connection.execute(
            "SELECT setting_value FROM app_settings WHERE setting_key = 'energy_tariff'"
        ).fetchone()
        saved_tariff_history = connection.execute(
            "SELECT effective_at, import_eur_kwh, export_eur_kwh FROM tariff_history ORDER BY effective_at, id"
        ).fetchall()
        first_reading = connection.execute("SELECT MIN(timestamp) AS timestamp FROM readings").fetchone()
    if saved is not None:
        try:
            config = DashboardHandler.apply_simulator_config(
                json.loads(saved["setting_value"], object_pairs_hook=reject_duplicate_json_keys)
            )
            with _simulator_control_lock:
                SIMULATOR_CONTROL.update(config)
            print("Ingestor: configuración del simulador recuperada de SQLite", flush=True)
        except (json.JSONDecodeError, RecursionError, TypeError, ValueError, OverflowError) as error:
            print(f"Ingestor: configuración guardada no válida ({error}); se usarán los valores iniciales", flush=True)
    if saved_tariff_history:
        history = [dict(row) for row in saved_tariff_history]
        current_tariff = {key: history[-1][key] for key in ("import_eur_kwh", "export_eur_kwh")}
        with _tariff_lock:
            TARIFF_SETTINGS.update(current_tariff)
            TARIFF_HISTORY[:] = history
        print("Ingestor: historial de tarifas recuperado de SQLite", flush=True)
    else:
        current_tariff = dict(TARIFF_DEFAULTS)
        if saved_tariff is not None:
            try:
                current_tariff = validate_tariff_config(
                    json.loads(saved_tariff["setting_value"], object_pairs_hook=reject_duplicate_json_keys)
                )
            except (json.JSONDecodeError, RecursionError, TypeError, ValueError, OverflowError) as error:
                print(f"Ingestor: tarifas guardadas no válidas ({error}); se usarán las iniciales", flush=True)
        baseline_at = first_reading["timestamp"] if first_reading and first_reading["timestamp"] else datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        baseline = {"effective_at": baseline_at, **current_tariff}
        with database_connection() as connection:
            connection.execute(
                "INSERT INTO tariff_history(effective_at, import_eur_kwh, export_eur_kwh) VALUES(?, ?, ?)",
                (baseline["effective_at"], baseline["import_eur_kwh"], baseline["export_eur_kwh"]),
            )
        with _tariff_lock:
            TARIFF_SETTINGS.update(current_tariff)
            TARIFF_HISTORY[:] = [baseline]
        if saved_tariff is not None:
            print("Ingestor: tarifas guardadas recuperadas como base del historial", flush=True)


def prune_expired_readings(
    stop_event: threading.Event | None = None,
    progress_callback: Callable[[int], None] | None = None,
) -> int:
    if DATA_RETENTION_DAYS == 0:
        return 0
    retention_window = timedelta(days=DATA_RETENTION_DAYS, seconds=MAX_ENERGY_GAP_SECONDS)
    cutoff = datetime.now(timezone.utc) - retention_window
    cutoff_iso = cutoff.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    deleted_total = 0
    for metric in METRICS:
        while stop_event is None or not stop_event.is_set():
            with database_connection() as connection:
                cursor = connection.execute(
                    """DELETE FROM readings WHERE event_id IN (
                           SELECT event_id FROM readings
                           WHERE metric = ? AND timestamp < ?
                           LIMIT ?
                       )""",
                    (metric, cutoff_iso, RETENTION_DELETE_BATCH_SIZE),
                )
                deleted = cursor.rowcount
            deleted_total += deleted
            if deleted and progress_callback is not None:
                progress_callback(deleted)
            if deleted < RETENTION_DELETE_BATCH_SIZE:
                break
            if stop_event is not None and stop_event.wait(RETENTION_BATCH_PAUSE_SECONDS):
                return deleted_total
    return deleted_total


def retention_status_payload() -> dict:
    with _retention_lock:
        stats = dict(_retention_stats)
    return {
        "data_retention_days": DATA_RETENTION_DAYS,
        "data_retention_last_run_at": stats["last_run_at"],
        "data_retention_last_deleted": stats["last_deleted"],
        "data_retention_deleted_total": stats["deleted_total"],
        "data_retention_last_success": stats["last_success"],
        "data_retention_running": stats["running"],
        "data_retention_current_run_deleted": stats["current_run_deleted"],
    }


def begin_retention_run() -> None:
    with _retention_lock:
        _retention_stats["running"] = True
        _retention_stats["current_run_deleted"] = 0


def record_retention_deletion(deleted: int) -> None:
    with _retention_lock:
        _retention_stats["current_run_deleted"] += deleted
        _retention_stats["deleted_total"] += deleted


def finish_retention_run(succeeded: bool) -> None:
    completed_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    with _retention_lock:
        _retention_stats["last_run_at"] = completed_at
        _retention_stats["last_deleted"] = _retention_stats["current_run_deleted"]
        _retention_stats["last_success"] = succeeded
        _retention_stats["running"] = False


def retention_cleanup_worker(stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        begin_retention_run()
        try:
            deleted = prune_expired_readings(stop_event, record_retention_deletion)
            finish_retention_run(True)
            if deleted:
                print(f"Ingestor: purgadas {deleted} lecturas con más de {DATA_RETENTION_DAYS} días", flush=True)
        except (sqlite3.Error, OSError) as error:
            finish_retention_run(False)
            print(f"Ingestor: no se pudo aplicar la retención del histórico ({error})", flush=True)
        if stop_event.wait(3600):
            break


def persist_simulator_config(config: dict) -> None:
    with database_connection() as connection:
        connection.execute(
            """INSERT INTO app_settings(setting_key, setting_value) VALUES('simulator_control', ?)
               ON CONFLICT(setting_key) DO UPDATE SET setting_value = excluded.setting_value""",
            (json.dumps(config),),
        )


def validate_tariff_config(payload: object, current: dict | None = None) -> dict:
    if not isinstance(payload, dict):
        raise ValueError("El cuerpo debe ser un objeto JSON")
    allowed = {"import_eur_kwh", "export_eur_kwh"}
    unknown = set(payload) - allowed
    if unknown:
        raise ValueError(f"Parámetros desconocidos: {', '.join(sorted(unknown))}")
    if not payload:
        raise ValueError("Indica al menos una tarifa")
    tariff = dict(TARIFF_DEFAULTS if current is None else current)
    for key in sorted(payload):
        value = payload[key]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{key} debe ser un número entre 0 y 10 €/kWh")
        try:
            numeric_value = float(value)
        except OverflowError as error:
            raise ValueError(f"{key} debe ser un número entre 0 y 10 €/kWh") from error
        if not math.isfinite(numeric_value) or not 0 <= numeric_value <= 10:
            raise ValueError(f"{key} debe ser un número entre 0 y 10 €/kWh")
        tariff[key] = numeric_value
    return tariff


def get_tariff_config() -> dict:
    with _tariff_lock:
        tariff = dict(TARIFF_SETTINGS)
        history = [dict(change) for change in TARIFF_HISTORY]
    return {"tariff": tariff, "defaults": dict(TARIFF_DEFAULTS), "history": history}


def persist_tariff_config(tariff: dict) -> dict:
    with database_connection() as connection:
        now = datetime.now(timezone.utc)
        previous = connection.execute(
            "SELECT effective_at FROM tariff_history ORDER BY effective_at DESC, id DESC LIMIT 1"
        ).fetchone()
        if previous is not None:
            previous_time = datetime.fromisoformat(previous["effective_at"].replace("Z", "+00:00"))
            now = max(now, previous_time + timedelta(milliseconds=1))
        effective_at = now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        connection.execute(
            """INSERT INTO app_settings(setting_key, setting_value) VALUES('energy_tariff', ?)
               ON CONFLICT(setting_key) DO UPDATE SET setting_value = excluded.setting_value""",
            (json.dumps(tariff),),
        )
        connection.execute(
            "INSERT INTO tariff_history(effective_at, import_eur_kwh, export_eur_kwh) VALUES(?, ?, ?)",
            (effective_at, tariff["import_eur_kwh"], tariff["export_eur_kwh"]),
        )
    return {"effective_at": effective_at, **tariff}


def get_tariff_history() -> list[dict]:
    with _tariff_lock:
        return [dict(change) for change in TARIFF_HISTORY]


def tariff_history_index(timestamp_iso: str, history: list[dict]) -> int:
    low = 0
    high = len(history)
    while low < high:
        middle = (low + high) // 2
        if history[middle]["effective_at"] <= timestamp_iso:
            low = middle + 1
        else:
            high = middle
    return low - 1


def tariff_for_timestamp(timestamp: datetime, history: list[dict]) -> dict:
    timestamp_iso = timestamp.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return history[max(0, tariff_history_index(timestamp_iso, history))]


def normalize_timestamp(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("timestamp debe ser texto ISO 8601")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp debe incluir zona horaria")
    return parsed.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def store_message(topic: str, raw_payload: bytes) -> tuple[bool, float]:
    metric = next((name for name, item in METRICS.items() if item["topic"] == topic), None)
    if metric is None:
        raise ValueError("tópico no reconocido")
    if len(raw_payload) > MAX_MQTT_PAYLOAD_BYTES:
        raise ValueError(f"el mensaje supera el límite de {MAX_MQTT_PAYLOAD_BYTES} bytes")
    payload = json.loads(raw_payload.decode("utf-8"), object_pairs_hook=reject_duplicate_json_keys)
    if not isinstance(payload, dict):
        raise ValueError("el mensaje debe ser un objeto JSON")
    event_id = payload.get("event_id")
    value = payload.get("value")
    unit = payload.get("unit")
    source = payload.get("source")
    battery_capacity_kwh = None
    if not isinstance(event_id, str) or not event_id or len(event_id) > 100:
        raise ValueError("event_id no válido")
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("value debe ser un número finito")
    definition = METRICS[metric]
    if not definition["min"] <= value <= definition["max"]:
        raise ValueError(f"value fuera del rango {definition['min']}–{definition['max']} {definition['unit']}")
    if unit != METRICS[metric]["unit"]:
        raise ValueError("la unidad no coincide con la magnitud")
    if metric == "battery":
        capacity = payload.get("battery_capacity_kwh", current_battery_capacity_kwh())
        if isinstance(capacity, bool) or not isinstance(capacity, (int, float)):
            raise ValueError("battery_capacity_kwh debe ser un número entre 0,1 y 1000 kWh")
        try:
            battery_capacity_kwh = float(capacity)
        except OverflowError as error:
            raise ValueError("battery_capacity_kwh debe ser un número entre 0,1 y 1000 kWh") from error
        if not math.isfinite(battery_capacity_kwh) or not 0.1 <= battery_capacity_kwh <= 1000:
            raise ValueError("battery_capacity_kwh debe ser un número entre 0,1 y 1000 kWh")
    if not isinstance(source, str) or not source or len(source) > 80:
        raise ValueError("source no válido")
    timestamp = normalize_timestamp(payload.get("timestamp"))
    received_now = datetime.now(timezone.utc)
    received_at = received_now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    measured_at = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    signed_delay_seconds = (received_now - measured_at).total_seconds()
    if signed_delay_seconds < -FUTURE_TOLERANCE_SECONDS:
        raise ValueError("timestamp está demasiado adelantado respecto al reloj del ingestor")
    delay_seconds = max(0.0, signed_delay_seconds)
    with database_connection() as connection:
        cursor = connection.execute(
            """INSERT OR IGNORE INTO readings
               (event_id, metric, value, unit, source, timestamp, received_at, battery_capacity_kwh)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (event_id, metric, float(value), unit, source, timestamp, received_at, battery_capacity_kwh),
        )
    return cursor.rowcount == 1, delay_seconds


def publish_current_simulator_config(client):
    with _simulator_config_update_lock:
        with _simulator_control_lock:
            config = dict(SIMULATOR_CONTROL)
        return client.publish(SIMULATOR_CONTROL_TOPIC, json.dumps(config), qos=1, retain=True)


def log_mqtt_connection_state(state: str, message: str) -> None:
    global _mqtt_last_connection_notice
    with _mqtt_connection_notice_lock:
        if state == _mqtt_last_connection_notice:
            return
        _mqtt_last_connection_notice = state
    print(message, flush=True)


def subscribe_mqtt_topic(client, topic: str) -> None:
    with _mqtt_subscription_lock:
        _mqtt_subscription_states[topic] = "pendiente"
    result, message_id = client.subscribe(topic, qos=1)
    if result != mqtt.MQTT_ERR_SUCCESS:
        with _mqtt_subscription_lock:
            _mqtt_subscription_states[topic] = f"error al solicitar ({result})"
        print(f"MQTT: no se pudo solicitar la suscripción a {topic} ({result})", flush=True)
        return
    with _mqtt_subscription_lock:
        _mqtt_pending_subscriptions[message_id] = topic


def mqtt_on_subscribe(client, userdata, message_id, reason_codes, properties) -> None:
    with _mqtt_subscription_lock:
        topic = _mqtt_pending_subscriptions.pop(message_id, None)
    if topic is None:
        return
    failures = [str(reason) for reason in reason_codes if reason.is_failure]
    if failures:
        with _mqtt_subscription_lock:
            _mqtt_subscription_states[topic] = f"rechazada ({', '.join(failures)})"
        print(f"MQTT: el broker rechazó la suscripción a {topic} ({', '.join(failures)})", flush=True)
    else:
        with _mqtt_subscription_lock:
            _mqtt_subscription_states[topic] = "aceptada"


def mqtt_subscription_snapshot() -> dict:
    with _mqtt_subscription_lock:
        return dict(_mqtt_subscription_states)


def mqtt_ingestion_ready(broker_connected: bool, subscriptions: dict) -> bool:
    return broker_connected and subscriptions.get("energy/+") == "aceptada"


def mqtt_on_connect(client, userdata, flags, reason_code, properties) -> None:
    global _mqtt_connected
    with _mqtt_lock:
        _mqtt_connected = not reason_code.is_failure
    if reason_code.is_failure:
        log_mqtt_connection_state("desconectado", f"MQTT: conexión rechazada ({reason_code})")
        return
    log_mqtt_connection_state("conectado", "MQTT: conectado al broker")
    subscribe_mqtt_topic(client, "energy/+")
    subscribe_mqtt_topic(client, SIMULATOR_STATUS_TOPIC)
    publish_info = publish_current_simulator_config(client)
    if publish_info.rc != mqtt.MQTT_ERR_SUCCESS:
        print(f"MQTT: no se pudo publicar la configuración del simulador ({publish_info.rc})", flush=True)


def mqtt_on_disconnect(client, userdata, disconnect_flags, reason_code, properties) -> None:
    global _mqtt_connected
    with _mqtt_lock:
        _mqtt_connected = False
    with _mqtt_subscription_lock:
        _mqtt_pending_subscriptions.clear()
        _mqtt_subscription_states.clear()
    log_mqtt_connection_state("desconectado", f"MQTT: conexión interrumpida ({reason_code})")


def acknowledge_message(client, message) -> None:
    if message.qos < 1:
        return
    result = client.ack(message.mid, message.qos)
    if result != mqtt.MQTT_ERR_SUCCESS:
        print(f"MQTT: no se pudo confirmar el mensaje {message.mid} ({result})", flush=True)


def mqtt_on_message(client, userdata, message) -> None:
    global _simulator_connected, _simulator_last_seen, _simulator_status_received_monotonic
    global _simulator_control_subscription_status
    if message.topic == SIMULATOR_STATUS_TOPIC:
        try:
            if len(message.payload) > MAX_MQTT_PAYLOAD_BYTES:
                raise ValueError(f"el mensaje supera el límite de {MAX_MQTT_PAYLOAD_BYTES} bytes")
            payload = json.loads(message.payload.decode("utf-8"), object_pairs_hook=reject_duplicate_json_keys)
            if not isinstance(payload, dict) or not isinstance(payload.get("online"), bool):
                raise ValueError("el estado del simulador debe incluir online como booleano")
            control_subscription = payload.get("control_subscription", "desconocida")
            if control_subscription not in ("desconocida", "pendiente", "aceptada", "rechazada", "error"):
                control_subscription = "desconocida"
            if payload["online"]:
                last_seen = normalize_timestamp(payload.get("updated_at"))
            elif payload.get("updated_at") is not None:
                last_seen = normalize_timestamp(payload["updated_at"])
            else:
                last_seen = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
            last_seen_time = datetime.fromisoformat(last_seen.replace("Z", "+00:00"))
            if (last_seen_time - datetime.now(timezone.utc)).total_seconds() > FUTURE_TOLERANCE_SECONDS:
                raise ValueError("updated_at está demasiado adelantado respecto al reloj del ingestor")
            with _simulator_status_lock:
                _simulator_connected = payload["online"]
                _simulator_last_seen = last_seen
                _simulator_status_received_monotonic = time.monotonic()
                _simulator_control_subscription_status = control_subscription
        except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, TypeError, ValueError) as error:
            print(f"MQTT: estado del simulador descartado ({error})", flush=True)
        acknowledge_message(client, message)
        return
    INGESTION_STATS.message_received()
    try:
        inserted, delay_seconds = store_message(message.topic, message.payload)
        if inserted:
            INGESTION_STATS.message_stored(delay_seconds)
        else:
            INGESTION_STATS.message_duplicated(delay_seconds)
        acknowledge_message(client, message)
    except (sqlite3.Error, OSError) as error:
        INGESTION_STATS.storage_error()
        print(f"MQTT: error al guardar {message.topic}: {error}", flush=True)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, TypeError, ValueError, OverflowError) as error:
        INGESTION_STATS.message_invalid()
        print(f"MQTT: lectura descartada en {message.topic}: {error}", flush=True)
        acknowledge_message(client, message)


def query_readings(metric: str, hours: int, limit: int) -> tuple[list[dict], int, int]:
    # All stored timestamps are canonical UTC strings, so the ISO comparison sorts correctly.
    cutoff = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() - hours * 3600, timezone.utc)
    cutoff_iso = cutoff.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    if metric in ("balance", "grid_import", "grid_export"):
        value_expression = {
            "balance": "p.value - c.value",
            "grid_import": "CASE WHEN p.value < c.value THEN c.value - p.value ELSE 0 END",
            "grid_export": "CASE WHEN p.value > c.value THEN p.value - c.value ELSE 0 END",
        }[metric]
        raw_query = f"""SELECT '{metric}:' || p.timestamp AS event_id, '{metric}' AS metric,
                            {value_expression} AS value, 'kW' AS unit, 'derived' AS source,
                            p.timestamp AS timestamp, 0 AS capacity_fallback,
                            0 AS capacity_fallback_count, NULL AS capacity_kwh
                     FROM (
                       SELECT timestamp, AVG(value) AS value FROM readings
                       WHERE metric = 'production' AND timestamp >= ? GROUP BY timestamp
                     ) AS p
                     JOIN (
                       SELECT timestamp, AVG(value) AS value FROM readings
                       WHERE metric = 'consumption' AND timestamp >= ? GROUP BY timestamp
                     ) AS c ON c.timestamp = p.timestamp"""
        raw_params = (cutoff_iso, cutoff_iso)
    elif metric == "battery_energy":
        raw_query = """SELECT event_id, 'battery_energy' AS metric,
                            value * COALESCE(battery_capacity_kwh, ?) / 100 AS value,
                            'kWh' AS unit, source, timestamp,
                            battery_capacity_kwh IS NULL AS capacity_fallback,
                            COALESCE(battery_capacity_kwh, ?) AS capacity_kwh,
                            (SELECT COUNT(*) FROM readings AS legacy
                             WHERE legacy.metric = 'battery' AND legacy.battery_capacity_kwh IS NULL
                               AND legacy.timestamp >= ?) AS capacity_fallback_count
                     FROM readings WHERE metric = 'battery' AND timestamp >= ?"""
        capacity_kwh = current_battery_capacity_kwh()
        raw_params = (capacity_kwh, capacity_kwh, cutoff_iso, cutoff_iso)
    else:
        raw_query = """SELECT event_id, metric, value, unit, source, timestamp,
                            0 AS capacity_fallback, 0 AS capacity_fallback_count, NULL AS capacity_kwh
                     FROM readings WHERE metric = ? AND timestamp >= ?"""
        raw_params = (metric, cutoff_iso)
    capacity_fallback_count = 0
    with database_connection() as connection:
        if limit <= 1:
            rows = connection.execute(
                f"""WITH raw AS ({raw_query}), counted AS (
                     SELECT *, COUNT(*) OVER () AS total FROM raw
                   )
                   SELECT * FROM counted ORDER BY timestamp DESC, event_id DESC LIMIT 1""",
                raw_params,
            ).fetchall()
        elif limit == 2:
            rows = connection.execute(
                f"""WITH raw AS ({raw_query}), numbered AS (
                     SELECT event_id, metric, value, unit, source, timestamp,
                            capacity_fallback, capacity_fallback_count, capacity_kwh,
                            ROW_NUMBER() OVER (ORDER BY timestamp ASC, event_id ASC) AS sequence,
                            COUNT(*) OVER () AS total
                     FROM raw
                   )
                   SELECT event_id, metric, value, unit, source, timestamp,
                          capacity_fallback, capacity_fallback_count, capacity_kwh, total FROM numbered
                   WHERE total <= ? OR sequence = 1 OR sequence = total
                   ORDER BY timestamp ASC, event_id ASC""",
                (*raw_params, limit),
            ).fetchall()
        elif limit <= 3:
            rows = connection.execute(
                f"""WITH raw AS ({raw_query}), numbered AS (
                     SELECT event_id, metric, value, unit, source, timestamp,
                            capacity_fallback, capacity_fallback_count, capacity_kwh,
                            ROW_NUMBER() OVER (ORDER BY timestamp ASC, event_id ASC) AS sequence,
                            COUNT(*) OVER () AS total,
                            MIN(timestamp) OVER () AS first_timestamp,
                            MAX(timestamp) OVER () AS last_timestamp
                     FROM raw
                   ), bucketed AS (
                     SELECT event_id, metric, value, unit, source, timestamp,
                            capacity_fallback, capacity_fallback_count, capacity_kwh, sequence, total,
                            ROW_NUMBER() OVER (
                              PARTITION BY CASE
                                WHEN total <= ? THEN sequence
                                WHEN julianday(first_timestamp) = julianday(last_timestamp)
                                  THEN CAST((sequence - 1) * (? - 1) / (total - 1) AS INTEGER)
                                ELSE CAST(
                                  (julianday(timestamp) - julianday(first_timestamp)) * (? - 1)
                                  / (julianday(last_timestamp) - julianday(first_timestamp)) AS INTEGER
                                )
                              END
                              ORDER BY sequence ASC
                            ) AS bucket_position
                     FROM numbered
                   )
                   SELECT event_id, metric, value, unit, source, timestamp,
                          capacity_fallback, capacity_fallback_count, capacity_kwh, total FROM bucketed
                   WHERE bucket_position = 1
                   ORDER BY timestamp ASC, event_id ASC""",
                (*raw_params, limit, limit, limit),
            ).fetchall()
        else:
            bucket_count = max(1, (limit - 2) // 2)
            rows = connection.execute(
                f"""WITH raw AS ({raw_query}), numbered AS (
                     SELECT event_id, metric, value, unit, source, timestamp,
                            capacity_fallback, capacity_fallback_count, capacity_kwh,
                            ROW_NUMBER() OVER (ORDER BY timestamp ASC, event_id ASC) AS sequence,
                            COUNT(*) OVER () AS total,
                            MIN(timestamp) OVER () AS first_timestamp,
                            MAX(timestamp) OVER () AS last_timestamp
                     FROM raw
                   ), grouped AS (
                     SELECT event_id, metric, value, unit, source, timestamp,
                            capacity_fallback, capacity_fallback_count, capacity_kwh, sequence, total,
                            CASE
                              WHEN total <= ? THEN sequence
                              WHEN julianday(first_timestamp) = julianday(last_timestamp)
                                THEN CAST((sequence - 1) * (? - 1) / (total - 1) AS INTEGER)
                              ELSE CAST(
                                (julianday(timestamp) - julianday(first_timestamp)) * (? - 1)
                                / (julianday(last_timestamp) - julianday(first_timestamp)) AS INTEGER
                              )
                            END AS bucket
                     FROM numbered
                   ), ranked AS (
                     SELECT event_id, metric, value, unit, source, timestamp,
                            capacity_fallback, capacity_fallback_count, capacity_kwh, sequence, total,
                            ROW_NUMBER() OVER (PARTITION BY bucket ORDER BY value ASC, sequence ASC) AS minimum_position,
                            ROW_NUMBER() OVER (PARTITION BY bucket ORDER BY value DESC, sequence ASC) AS maximum_position
                     FROM grouped
                   )
                   SELECT event_id, metric, value, unit, source, timestamp,
                          capacity_fallback, capacity_fallback_count, capacity_kwh, total FROM ranked
                   WHERE total <= ? OR sequence = 1 OR sequence = total
                      OR minimum_position = 1 OR maximum_position = 1
                   ORDER BY timestamp ASC, event_id ASC""",
                (*raw_params, limit, bucket_count, bucket_count, limit),
            ).fetchall()
    readings = []
    total_count = 0
    for row in rows:
        reading = dict(row)
        total_count = int(reading.pop("total", 0))
        capacity_fallback_count = int(reading.pop("capacity_fallback_count", 0))
        if metric == "battery_energy":
            reading["capacity_fallback"] = bool(reading["capacity_fallback"])
            reading["capacity_kwh"] = float(reading["capacity_kwh"])
        else:
            reading.pop("capacity_fallback", None)
            reading.pop("capacity_kwh", None)
        readings.append(reading)
    return readings, total_count, capacity_fallback_count


def split_balance_energy(start_kw: float, end_kw: float, duration_seconds: float) -> tuple[float, float]:
    """Return estimated imported and exported energy for a linear power segment."""
    duration_hours = duration_seconds / 3600
    if start_kw >= 0 and end_kw >= 0:
        return 0.0, (start_kw + end_kw) * 0.5 * duration_hours
    if start_kw <= 0 and end_kw <= 0:
        return -(start_kw + end_kw) * 0.5 * duration_hours, 0.0

    zero_fraction = -start_kw / (end_kw - start_kw)
    if start_kw < 0:
        return (
            -start_kw * duration_hours * zero_fraction * 0.5,
            end_kw * duration_hours * (1 - zero_fraction) * 0.5,
        )
    return (
        -end_kw * duration_hours * (1 - zero_fraction) * 0.5,
        start_kw * duration_hours * zero_fraction * 0.5,
    )


def calculate_balance_costs(
    start_time: datetime,
    end_time: datetime,
    start_kw: float,
    end_kw: float,
    history: list[dict],
) -> tuple[float, float]:
    duration = (end_time - start_time).total_seconds()
    if duration <= 0:
        return 0.0, 0.0
    boundaries = [start_time]
    start_iso = start_time.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    end_iso = end_time.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    change_index = tariff_history_index(start_iso, history) + 1
    while change_index < len(history) and history[change_index]["effective_at"] < end_iso:
        boundaries.append(datetime.fromisoformat(history[change_index]["effective_at"].replace("Z", "+00:00")))
        change_index += 1
    boundaries.append(end_time)

    import_cost = 0.0
    export_credit = 0.0
    for segment_start, segment_end in zip(boundaries, boundaries[1:]):
        start_ratio = (segment_start - start_time).total_seconds() / duration
        end_ratio = (segment_end - start_time).total_seconds() / duration
        segment_start_kw = start_kw + (end_kw - start_kw) * start_ratio
        segment_end_kw = start_kw + (end_kw - start_kw) * end_ratio
        imported, exported = split_balance_energy(
            segment_start_kw,
            segment_end_kw,
            (segment_end - segment_start).total_seconds(),
        )
        tariff = tariff_for_timestamp(segment_start, history)
        import_cost += imported * tariff["import_eur_kwh"]
        export_credit += exported * tariff["export_eur_kwh"]
    return import_cost, export_credit


def calculate_energy(metric: str, tariff_history: list[dict] | None = None) -> dict:
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=ENERGY_WINDOW_HOURS)
    query_start = cutoff - timedelta(seconds=MAX_ENERGY_GAP_SECONDS)
    query_start_iso = query_start.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    now_iso = now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    with database_connection() as connection:
        if metric == "balance":
            rows = connection.execute(
                """SELECT p.timestamp, p.value - c.value AS value
                   FROM (
                     SELECT timestamp, AVG(value) AS value FROM readings
                     WHERE metric = 'production' AND timestamp >= ? AND timestamp <= ? GROUP BY timestamp
                   ) AS p
                   JOIN (
                     SELECT timestamp, AVG(value) AS value FROM readings
                     WHERE metric = 'consumption' AND timestamp >= ? AND timestamp <= ? GROUP BY timestamp
                   ) AS c ON c.timestamp = p.timestamp
                   ORDER BY p.timestamp ASC""",
                (query_start_iso, now_iso, query_start_iso, now_iso),
            ).fetchall()
        else:
            rows = connection.execute(
                """SELECT timestamp, value FROM readings
                   WHERE metric = ? AND timestamp >= ? AND timestamp <= ? ORDER BY timestamp ASC""",
                (metric, query_start_iso, now_iso),
            ).fetchall()

    energy_kwh = 0.0
    imported_kwh = 0.0
    exported_kwh = 0.0
    import_cost = 0.0
    export_credit = 0.0
    if metric == "balance":
        tariff_history = tariff_history if tariff_history is not None else get_tariff_history()
    else:
        tariff_history = []
    covered_seconds = 0.0
    reading_count = 0
    previous = None
    for row in rows:
        current_time = datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
        current_value = float(row["value"])
        if cutoff <= current_time <= now:
            reading_count += 1
        if previous is not None:
            previous_time, previous_value = previous
            interval = (current_time - previous_time).total_seconds()
            if 0 < interval <= MAX_ENERGY_GAP_SECONDS:
                segment_start = max(previous_time, cutoff)
                segment_end = min(current_time, now)
                segment_duration = (segment_end - segment_start).total_seconds()
                if segment_duration > 0:
                    start_ratio = (segment_start - previous_time).total_seconds() / interval
                    end_ratio = (segment_end - previous_time).total_seconds() / interval
                    start_value = previous_value + (current_value - previous_value) * start_ratio
                    end_value = previous_value + (current_value - previous_value) * end_ratio
                    energy_kwh += (start_value + end_value) * 0.5 * segment_duration / 3600
                    if metric == "balance":
                        imported, exported = split_balance_energy(start_value, end_value, segment_duration)
                        imported_kwh += imported
                        exported_kwh += exported
                        imported_cost, exported_credit = calculate_balance_costs(
                            segment_start,
                            segment_end,
                            start_value,
                            end_value,
                            tariff_history,
                        )
                        import_cost += imported_cost
                        export_credit += exported_credit
                    covered_seconds += segment_duration
        previous = (current_time, current_value)

    coverage = min(100.0, covered_seconds * 100 / (ENERGY_WINDOW_HOURS * 3600))
    result = {
        "kwh": round(energy_kwh, 3) if covered_seconds else None,
        "coverage_percent": round(coverage, 1),
        "covered_minutes": round(covered_seconds / 60, 1),
        "reading_count": reading_count,
        "max_gap_seconds": MAX_ENERGY_GAP_SECONDS,
    }
    if metric == "balance":
        result["grid_import_kwh"] = round(imported_kwh, 3) if covered_seconds else None
        result["grid_export_kwh"] = round(exported_kwh, 3) if covered_seconds else None
        result["estimated_import_cost_eur"] = round(import_cost, 6) if covered_seconds else None
        result["estimated_export_credit_eur"] = round(export_credit, 6) if covered_seconds else None
        result["estimated_net_cost_eur"] = round(import_cost - export_credit, 6) if covered_seconds else None
    return result


def calculate_daily_energy(days: int = 7) -> dict:
    tariff_config = get_tariff_config()
    tariff = tariff_config["tariff"]
    tariff_history = tariff_config["history"]
    now = datetime.now(ENERGY_TIMEZONE)
    today = now.date()
    local_days = [today - timedelta(days=offset) for offset in reversed(range(days))]
    buckets = []
    for day in local_days:
        start = datetime.combine(day, datetime.min.time(), ENERGY_TIMEZONE)
        end = min(datetime.combine(day + timedelta(days=1), datetime.min.time(), ENERGY_TIMEZONE), now)
        start_utc = start.astimezone(timezone.utc)
        end_utc = end.astimezone(timezone.utc)
        buckets.append({
            "date": day.isoformat(),
            "start": start_utc,
            "end": end_utc,
            "duration_seconds": max(0.0, (end_utc - start_utc).total_seconds()),
        })

    query_start = buckets[0]["start"] - timedelta(seconds=MAX_ENERGY_GAP_SECONDS)
    query_end = now.astimezone(timezone.utc)
    query_start_iso = query_start.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    query_end_iso = query_end.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    result = []
    for bucket in buckets:
        result.append({
            "date": bucket["date"],
            "duration_hours": round(bucket["duration_seconds"] / 3600, 6),
            "series": {
                metric: {"kwh": None, "coverage_percent": 0.0, "covered_minutes": 0.0}
                for metric in ("production", "consumption", "balance", "grid_import", "grid_export")
            },
        })

    with database_connection() as connection:
        for metric in ("production", "consumption", "balance"):
            if metric == "balance":
                cursor = connection.execute(
                    """SELECT p.timestamp, p.value - c.value AS value
                       FROM (
                         SELECT timestamp, AVG(value) AS value FROM readings
                         WHERE metric = 'production' AND timestamp >= ? AND timestamp <= ? GROUP BY timestamp
                       ) AS p
                       JOIN (
                         SELECT timestamp, AVG(value) AS value FROM readings
                         WHERE metric = 'consumption' AND timestamp >= ? AND timestamp <= ? GROUP BY timestamp
                       ) AS c ON c.timestamp = p.timestamp
                       ORDER BY p.timestamp ASC""",
                    (query_start_iso, query_end_iso, query_start_iso, query_end_iso),
                )
            else:
                cursor = connection.execute(
                    """SELECT timestamp, value FROM readings
                       WHERE metric = ? AND timestamp >= ? AND timestamp <= ? ORDER BY timestamp ASC""",
                    (metric, query_start_iso, query_end_iso),
                )

            totals = [{"energy_kwh": 0.0, "covered_seconds": 0.0} for _ in buckets]
            if metric == "balance":
                for total in totals:
                    total["grid_import_kwh"] = 0.0
                    total["grid_export_kwh"] = 0.0
                    total["import_cost_eur"] = 0.0
                    total["export_credit_eur"] = 0.0
            bucket_index = 0
            previous = None
            for row in cursor:
                current_time = datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
                current_value = float(row["value"])
                if previous is not None:
                    previous_time, previous_value = previous
                    interval = (current_time - previous_time).total_seconds()
                    if 0 < interval <= MAX_ENERGY_GAP_SECONDS:
                        segment_start = max(previous_time, buckets[0]["start"])
                        segment_end = min(current_time, query_end)
                        while bucket_index < len(buckets) and buckets[bucket_index]["end"] <= segment_start:
                            bucket_index += 1
                        index = bucket_index
                        while index < len(buckets) and buckets[index]["start"] < segment_end:
                            clipped_start = max(segment_start, buckets[index]["start"])
                            clipped_end = min(segment_end, buckets[index]["end"])
                            duration = (clipped_end - clipped_start).total_seconds()
                            if duration > 0:
                                start_ratio = (clipped_start - previous_time).total_seconds() / interval
                                end_ratio = (clipped_end - previous_time).total_seconds() / interval
                                start_value = previous_value + (current_value - previous_value) * start_ratio
                                end_value = previous_value + (current_value - previous_value) * end_ratio
                                totals[index]["energy_kwh"] += (start_value + end_value) * 0.5 * duration / 3600
                                if metric == "balance":
                                    imported, exported = split_balance_energy(start_value, end_value, duration)
                                    totals[index]["grid_import_kwh"] += imported
                                    totals[index]["grid_export_kwh"] += exported
                                    import_cost, export_credit = calculate_balance_costs(
                                        clipped_start,
                                        clipped_end,
                                        start_value,
                                        end_value,
                                        tariff_history,
                                    )
                                    totals[index]["import_cost_eur"] += import_cost
                                    totals[index]["export_credit_eur"] += export_credit
                                totals[index]["covered_seconds"] += duration
                            if buckets[index]["end"] <= segment_end:
                                index += 1
                            else:
                                break
                        bucket_index = min(index, len(buckets) - 1)
                previous = (current_time, current_value)

            for index, total in enumerate(totals):
                duration_seconds = total["covered_seconds"]
                window_seconds = buckets[index]["duration_seconds"]
                coverage = min(100.0, duration_seconds * 100 / window_seconds) if window_seconds else 0.0
                result[index]["series"][metric] = {
                    "kwh": round(total["energy_kwh"], 6) if duration_seconds else None,
                    "coverage_percent": round(coverage, 1),
                    "covered_minutes": round(duration_seconds / 60, 1),
                }
                if metric == "balance":
                    for derived_metric, key in (("grid_import", "grid_import_kwh"), ("grid_export", "grid_export_kwh")):
                        result[index]["series"][derived_metric] = {
                            "kwh": round(total[key], 6) if duration_seconds else None,
                            "coverage_percent": round(coverage, 1),
                            "covered_minutes": round(duration_seconds / 60, 1),
                        }
                    import_cost = total["import_cost_eur"]
                    export_credit = total["export_credit_eur"]
                    result[index]["estimated_import_cost_eur"] = round(import_cost, 6) if duration_seconds else None
                    result[index]["estimated_export_credit_eur"] = round(export_credit, 6) if duration_seconds else None
                    result[index]["estimated_net_cost_eur"] = round(import_cost - export_credit, 6) if duration_seconds else None
                    imported_kwh = total["grid_import_kwh"]
                    exported_kwh = total["grid_export_kwh"]
                    result[index]["effective_import_eur_kwh"] = round(import_cost / imported_kwh, 6) if imported_kwh > 0 else None
                    result[index]["effective_export_eur_kwh"] = round(export_credit / exported_kwh, 6) if exported_kwh > 0 else None

    return {
        "timezone": str(ENERGY_TIMEZONE),
        "tariff": tariff,
        "days": result,
        "max_gap_seconds": MAX_ENERGY_GAP_SECONDS,
    }


class DashboardHandler(BaseHTTPRequestHandler):
    def send_response(self, code: int, message: str | None = None) -> None:
        self.response_started = True
        super().send_response(code, message)

    def send_error(self, code: int, message: str | None = None, explain: str | None = None) -> None:
        self.close_connection = True
        try:
            description = HTTPStatus(code).phrase
        except ValueError:
            description = "Error HTTP"
        self.send_json({"error": description}, code)

    def end_headers(self) -> None:
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "same-origin")
        self.send_header("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
        self.send_header("Cache-Control", "no-store")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; base-uri 'none'; object-src 'none'; frame-ancestors 'none'; "
            "form-action 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; "
            "connect-src 'self'; img-src 'self' data:; font-src 'self'",
        )
        super().end_headers()

    def send_json(self, data: object, status: int = 200) -> None:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        if status == HTTPStatus.SERVICE_UNAVAILABLE:
            self.send_header("Retry-After", "5")
        self.end_headers()
        self.wfile.write(body)

    def parsed_request_url(self) -> ParseResult | None:
        try:
            return urlparse(self.path)
        except ValueError:
            self.send_json({"error": "URL de solicitud no válida"}, 400)
            return None

    def validate_scalar_query(self, query: dict, allowed: set[str]) -> bool:
        unknown = sorted(set(query) - allowed)
        if unknown:
            self.send_json({"error": "Parámetros no reconocidos", "parameters": unknown}, 400)
            return False
        repeated = sorted(key for key, values in query.items() if len(values) != 1)
        if repeated:
            self.send_json({"error": "Cada parámetro solo puede aparecer una vez", "parameters": repeated}, 400)
            return False
        return True

    def do_GET(self) -> None:
        self.response_started = False
        try:
            self.dispatch_get()
        except (sqlite3.Error, OSError) as error:
            print(f"HTTP: no se pudo completar GET {self.path}: {error}", flush=True)
            if getattr(self, "response_started", False):
                return
            try:
                self.send_json({"error": "El servicio de datos no está disponible temporalmente"}, 503)
            except OSError:
                pass

    def dispatch_get(self) -> None:
        parsed = self.parsed_request_url()
        if parsed is None:
            return
        if parsed.path in {
            "/healthz", "/api/simulator/config", "/api/tariff", "/api/tariff.csv", "/api/status", "/api/energy",
        } and not self.validate_scalar_query(parse_qs(parsed.query, keep_blank_values=True), set()):
            return
        if parsed.path == "/healthz":
            self.health_payload()
        elif parsed.path == "/api/simulator/config":
            self.send_json(self.simulator_config_payload())
        elif parsed.path == "/api/tariff":
            self.send_json(get_tariff_config())
        elif parsed.path == "/api/tariff.csv":
            self.tariff_history_csv()
        elif parsed.path == "/api/status":
            self.send_json(self.status_payload())
        elif parsed.path == "/api/readings":
            self.readings_payload(parse_qs(parsed.query, keep_blank_values=True))
        elif parsed.path == "/api/export.csv":
            self.export_csv(parse_qs(parsed.query, keep_blank_values=True))
        elif parsed.path == "/api/energy":
            self.send_json(self.energy_payload())
        elif parsed.path == "/api/energy/daily":
            self.daily_energy_payload(parse_qs(parsed.query, keep_blank_values=True))
        elif parsed.path == "/api/energy/daily.csv":
            self.daily_energy_csv(parse_qs(parsed.query, keep_blank_values=True))
        elif parsed.path == "/" or parsed.path == "/index.html":
            self.serve_index()
        else:
            self.send_json({"error": "No encontrado"}, 404)

    def do_POST(self) -> None:
        parsed = self.parsed_request_url()
        if parsed is None:
            return
        if parsed.path not in ("/api/simulator/config", "/api/tariff"):
            self.send_json({"error": "No encontrado"}, 404)
            return
        if not self.validate_scalar_query(parse_qs(parsed.query, keep_blank_values=True), set()):
            return
        origin = self.headers.get("Origin")
        if origin:
            try:
                parsed_origin = urlparse(origin)
            except ValueError:
                parsed_origin = None
            request_host = self.headers.get("Host", "")
            request_scheme = self.headers.get("X-Forwarded-Proto", "http").split(",", 1)[0].strip().lower()
            if (
                parsed_origin is None
                or not request_host
                or parsed_origin.scheme != request_scheme
                or parsed_origin.netloc.casefold() != request_host.casefold()
            ):
                self.send_json({"error": "El origen de la solicitud no está permitido"}, 403)
                return
        content_type = self.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
        if content_type != "application/json":
            self.send_json({"error": "Content-Type debe ser application/json"}, 415)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_json({"error": "Content-Length no válido"}, 400)
            return
        if length <= 0:
            self.send_json({"error": "El cuerpo JSON no puede estar vacío"}, 400)
            return
        if length > 4096:
            self.send_json({"error": "El cuerpo no puede superar los 4096 bytes"}, 413)
            return
        try:
            payload = json.loads(
                self.rfile.read(length).decode("utf-8"),
                object_pairs_hook=reject_duplicate_json_keys,
            )
            if parsed.path == "/api/tariff":
                try:
                    with _tariff_lock:
                        tariff = validate_tariff_config(payload, TARIFF_SETTINGS)
                        changed = tariff != TARIFF_SETTINGS
                        if changed:
                            change = persist_tariff_config(tariff)
                            TARIFF_SETTINGS.update(tariff)
                            TARIFF_HISTORY.append(change)
                except (sqlite3.Error, OSError) as error:
                    print(f"HTTP: no se pudieron guardar las tarifas: {error}", flush=True)
                    self.send_json({"error": "No se pudieron guardar las tarifas temporalmente"}, 503)
                    return
                self.send_json({"ok": True, **get_tariff_config()}, 202 if changed else 200)
                return
            with _simulator_config_update_lock:
                config = self.apply_simulator_config(payload)
                try:
                    persist_simulator_config(config)
                except (sqlite3.Error, OSError) as error:
                    print(f"HTTP: no se pudo guardar la configuración del simulador: {error}", flush=True)
                    self.send_json({"error": "No se pudo guardar la configuración temporalmente"}, 503)
                    return
                with _simulator_control_lock:
                    SIMULATOR_CONTROL.update(config)
        except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, TypeError, ValueError) as error:
            self.send_json({"error": str(error)}, 400)
            return
        with _mqtt_lock:
            client = _mqtt_client if _mqtt_connected else None
        publish_queued = False
        publish_error = None
        if client is not None:
            try:
                publish_info = publish_current_simulator_config(client)
                publish_queued = publish_info.rc == mqtt.MQTT_ERR_SUCCESS
                if not publish_queued:
                    publish_error = f"No se pudo encolar la publicación MQTT ({publish_info.rc}); se intentará al reconectar"
            except (OSError, RuntimeError, ValueError) as error:
                print(f"HTTP: configuración guardada, pero falló su publicación MQTT: {error}", flush=True)
                publish_error = "Configuración guardada; se enviará al reconectar con el broker"
        else:
            publish_error = "Broker desconectado; se enviará al reconectar"
        self.send_json({"ok": True, "publish_queued": publish_queued, "config": config, "message": publish_error}, 202)

    def simulator_config_payload(self) -> dict:
        with _simulator_control_lock:
            config = dict(SIMULATOR_CONTROL)
        config["defaults"] = dict(SIMULATOR_DEFAULT_CONTROL)
        with _mqtt_lock:
            config["mqtt_connected"] = _mqtt_connected
        config.update(simulator_presence_snapshot())
        return config

    @staticmethod
    def apply_simulator_config(payload: object) -> dict:
        if not isinstance(payload, dict):
            raise ValueError("El cuerpo debe ser un objeto JSON")
        allowed = {
            "paused", "battery_capacity_kwh", "battery_charge_efficiency", "battery_discharge_efficiency",
            "battery_min_soc_percent", "battery_max_soc_percent",
            "duplicate_every", "drop_every", "delay_every", "delay_seconds", "invalid_every", "invalid_kind",
            "solar_peak_kw", "consumption_scale", "latitude", "longitude",
        }
        unknown = set(payload) - allowed
        if unknown:
            raise ValueError(f"Parámetros desconocidos: {', '.join(sorted(unknown))}")
        if not payload:
            raise ValueError("Indica al menos un parámetro")
        validated = {}
        for key in ("duplicate_every", "drop_every", "delay_every", "invalid_every"):
            if key in payload:
                value = payload[key]
                if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= 10000:
                    raise ValueError(f"{key} debe ser un entero entre 0 y 10000")
                validated[key] = value
        if "invalid_kind" in payload:
            value = payload["invalid_kind"]
            if value not in ("unit", "range"):
                raise ValueError("invalid_kind debe ser 'unit' o 'range'")
            validated["invalid_kind"] = value
        if "delay_seconds" in payload:
            value = payload["delay_seconds"]
            try:
                numeric_value = float(value)
            except (OverflowError, TypeError, ValueError):
                numeric_value = math.nan
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(numeric_value) or not 0 <= numeric_value <= 300:
                raise ValueError("delay_seconds debe estar entre 0 y 300")
            validated["delay_seconds"] = numeric_value
        for key, minimum, maximum in (
            ("battery_capacity_kwh", 0.1, 1000),
            ("battery_charge_efficiency", 0.1, 1),
            ("battery_discharge_efficiency", 0.1, 1),
            ("battery_min_soc_percent", 0, 99),
            ("battery_max_soc_percent", 1, 100),
            ("solar_peak_kw", 0, 30),
            ("consumption_scale", 0.1, 10),
            ("latitude", -90, 90),
            ("longitude", -180, 180),
        ):
            if key in payload:
                value = payload[key]
                try:
                    numeric_value = float(value)
                except (OverflowError, TypeError, ValueError):
                    numeric_value = math.nan
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(numeric_value) or not minimum <= numeric_value <= maximum:
                    raise ValueError(f"{key} debe estar entre {minimum} y {maximum}")
                validated[key] = numeric_value
        if "paused" in payload:
            if not isinstance(payload["paused"], bool):
                raise ValueError("paused debe ser true o false")
            validated["paused"] = payload["paused"]
        with _simulator_control_lock:
            config = dict(SIMULATOR_CONTROL)
        config.update(validated)
        if config["battery_min_soc_percent"] >= config["battery_max_soc_percent"]:
            raise ValueError("battery_min_soc_percent debe ser menor que battery_max_soc_percent")
        return config

    def health_payload(self) -> None:
        with _mqtt_lock:
            broker_connected = _mqtt_connected
        subscriptions = mqtt_subscription_snapshot()
        service_status = {
            **process_lifetime_payload(),
            **retention_status_payload(),
            "mqtt_connected": broker_connected,
            "mqtt_subscriptions": subscriptions,
            **simulator_presence_snapshot(),
        }
        try:
            with database_connection() as connection:
                connection.execute("SELECT 1").fetchone()
        except (sqlite3.Error, OSError) as error:
            print(f"HTTP: health check no disponible porque SQLite falló: {error}", flush=True)
            self.send_json({
                "status": "unhealthy",
                "database": "unavailable",
                "ingestion_ready": False,
                "error": "La base de datos no está disponible temporalmente",
                **service_status,
            }, 503)
            return
        ingestion_ready = mqtt_ingestion_ready(broker_connected, subscriptions)
        self.send_json({
            "status": "ok",
            "database": "ok",
            "ingestion_ready": ingestion_ready,
            **service_status,
        })

    def status_payload(self) -> dict:
        now = datetime.now(timezone.utc)
        with database_connection() as connection:
            rows = []
            for metric in METRICS:
                row = connection.execute(
                    """SELECT metric, timestamp, value FROM readings
                       WHERE metric = ? ORDER BY timestamp DESC, received_at DESC LIMIT 1""",
                    (metric,),
                ).fetchone()
                if row is not None:
                    rows.append(row)
        latest = {row["metric"]: row for row in rows}
        sources = {}
        for metric, definition in METRICS.items():
            reading = latest.get(metric)
            timestamp = reading["timestamp"] if reading else None
            age = None
            if timestamp:
                age = max(0, (now - datetime.fromisoformat(timestamp.replace("Z", "+00:00"))).total_seconds())
            sources[metric] = {
                "label": definition["label"],
                "unit": definition["unit"],
                "value": reading["value"] if reading else None,
                "last_seen": timestamp,
                "age_seconds": round(age, 1) if age is not None else None,
                "online": age is not None and age <= STALE_AFTER_SECONDS,
            }
        with _mqtt_lock:
            connected = _mqtt_connected
        subscriptions = mqtt_subscription_snapshot()
        with _simulator_control_lock:
            simulator_paused = SIMULATOR_CONTROL["paused"]
            battery_min_soc_percent = SIMULATOR_CONTROL["battery_min_soc_percent"]
            battery_max_soc_percent = SIMULATOR_CONTROL["battery_max_soc_percent"]
        database_size_bytes = sqlite_file_size(DATABASE_PATH)
        database_wal_size_bytes = sqlite_file_size(Path(f"{DATABASE_PATH}-wal"))
        database_total_size_bytes = (
            database_size_bytes + database_wal_size_bytes
            if database_size_bytes is not None and database_wal_size_bytes is not None
            else None
        )
        return {
            **process_lifetime_payload(now),
            **retention_status_payload(),
            "database_size_bytes": database_size_bytes,
            "database_wal_size_bytes": database_wal_size_bytes,
            "database_total_size_bytes": database_total_size_bytes,
            "mqtt_connected": connected,
            "mqtt_subscriptions": subscriptions,
            "ingestion_ready": mqtt_ingestion_ready(connected, subscriptions),
            **simulator_presence_snapshot(),
            "simulator_paused": simulator_paused,
            "battery_capacity_kwh": current_battery_capacity_kwh(),
            "battery_min_soc_percent": battery_min_soc_percent,
            "battery_max_soc_percent": battery_max_soc_percent,
            "sources": sources,
            "ingestion": INGESTION_STATS.snapshot(),
            "stale_after_seconds": STALE_AFTER_SECONDS,
            "timezone": str(ENERGY_TIMEZONE),
            "server_time": now.isoformat(timespec="seconds").replace("+00:00", "Z"),
        }

    def energy_payload(self) -> dict:
        tariff_config = get_tariff_config()
        tariff = tariff_config["tariff"]
        series = {
            metric: calculate_energy(metric, tariff_config["history"])
            for metric in ("production", "consumption", "balance")
        }
        balance = series["balance"]
        return {
            "window_hours": ENERGY_WINDOW_HOURS,
            "window_end": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "tariff": tariff,
            "estimated_import_cost_eur": balance["estimated_import_cost_eur"],
            "estimated_export_credit_eur": balance["estimated_export_credit_eur"],
            "estimated_net_cost_eur": balance["estimated_net_cost_eur"],
            "series": series,
        }

    def parse_daily_days(self, query: dict) -> int | None:
        if not self.validate_scalar_query(query, {"days"}):
            return None
        try:
            days = int(query.get("days", ["7"])[0])
        except ValueError:
            self.send_json({"error": "days debe ser un número entero"}, 400)
            return None
        if not 1 <= days <= 31:
            self.send_json({"error": "days debe estar entre 1 y 31"}, 400)
            return None
        return days

    def daily_energy_payload(self, query: dict) -> None:
        days = self.parse_daily_days(query)
        if days is None:
            return
        self.send_json(calculate_daily_energy(days))

    def daily_energy_csv(self, query: dict) -> None:
        days = self.parse_daily_days(query)
        if days is None:
            return
        data = calculate_daily_energy(days)
        output = io.StringIO(newline="")
        writer = csv.writer(output, delimiter=";", lineterminator="\r\n")
        writer.writerow([
            "Fecha local", "Duración del día (h)",
            "Producción (kWh)", "Cobertura producción (%)",
            "Consumo (kWh)", "Cobertura consumo (%)",
            "Balance neto (kWh)", "Cobertura balance (%)",
            "Importación estimada de red (kWh)", "Cobertura importación (%)",
            "Excedente estimado a red (kWh)", "Cobertura excedente (%)", "Zona horaria",
            "Coste estimado de importación (EUR)", "Crédito estimado por excedente (EUR)", "Coste neto estimado (EUR)",
            "Precio medio aplicado importación (EUR/kWh)", "Precio medio aplicado excedente (EUR/kWh)",
        ])
        def csv_number(value: object) -> str:
            return "" if value is None else str(value).replace(".", ",")

        totals = {
            metric: {"kwh": 0.0, "has_data": False, "covered_hours": 0.0}
            for metric in ("production", "consumption", "balance", "grid_import", "grid_export")
        }
        tariff_cost_totals = {"import": 0.0, "export": 0.0, "net": 0.0}
        total_hours = 0.0
        for day in data["days"]:
            production = day["series"]["production"]
            consumption = day["series"]["consumption"]
            balance = day["series"]["balance"]
            grid_import = day["series"]["grid_import"]
            grid_export = day["series"]["grid_export"]
            duration_hours = float(day["duration_hours"])
            total_hours += duration_hours
            for metric in totals:
                series = day["series"][metric]
                if series["kwh"] is not None:
                    totals[metric]["kwh"] += float(series["kwh"])
                    totals[metric]["has_data"] = True
                totals[metric]["covered_hours"] += float(series["covered_minutes"]) / 60
            if day["estimated_import_cost_eur"] is not None:
                tariff_cost_totals["import"] += float(day["estimated_import_cost_eur"])
            if day["estimated_export_credit_eur"] is not None:
                tariff_cost_totals["export"] += float(day["estimated_export_credit_eur"])
            if day["estimated_net_cost_eur"] is not None:
                tariff_cost_totals["net"] += float(day["estimated_net_cost_eur"])
            writer.writerow([
                day["date"],
                csv_number(day["duration_hours"]),
                csv_number(production["kwh"]), csv_number(production["coverage_percent"]),
                csv_number(consumption["kwh"]), csv_number(consumption["coverage_percent"]),
                csv_number(balance["kwh"]), csv_number(balance["coverage_percent"]),
                csv_number(grid_import["kwh"]), csv_number(grid_import["coverage_percent"]),
                csv_number(grid_export["kwh"]), csv_number(grid_export["coverage_percent"]),
                data["timezone"],
                csv_number(day["estimated_import_cost_eur"]),
                csv_number(day["estimated_export_credit_eur"]),
                csv_number(day["estimated_net_cost_eur"]),
                csv_number(day["effective_import_eur_kwh"]),
                csv_number(day["effective_export_eur_kwh"]),
            ])
        total_coverage = {
            metric: round(values["covered_hours"] * 100 / total_hours, 1) if total_hours else 0.0
            for metric, values in totals.items()
        }
        writer.writerow([
            "TOTAL PERIODO",
            csv_number(round(total_hours, 6)),
            csv_number(round(totals["production"]["kwh"], 3)) if totals["production"]["has_data"] else "",
            csv_number(total_coverage["production"]),
            csv_number(round(totals["consumption"]["kwh"], 3)) if totals["consumption"]["has_data"] else "",
            csv_number(total_coverage["consumption"]),
            csv_number(round(totals["balance"]["kwh"], 3)) if totals["balance"]["has_data"] else "",
            csv_number(total_coverage["balance"]),
            csv_number(round(totals["grid_import"]["kwh"], 3)) if totals["grid_import"]["has_data"] else "",
            csv_number(total_coverage["grid_import"]),
            csv_number(round(totals["grid_export"]["kwh"], 3)) if totals["grid_export"]["has_data"] else "",
            csv_number(total_coverage["grid_export"]),
            data["timezone"],
            csv_number(round(tariff_cost_totals["import"], 2)) if totals["grid_import"]["has_data"] else "",
            csv_number(round(tariff_cost_totals["export"], 2)) if totals["grid_export"]["has_data"] else "",
            csv_number(round(tariff_cost_totals["net"], 2)) if totals["grid_import"]["has_data"] and totals["grid_export"]["has_data"] else "",
            csv_number(tariff_cost_totals["import"] / totals["grid_import"]["kwh"]) if totals["grid_import"]["kwh"] > 0 else "",
            csv_number(tariff_cost_totals["export"] / totals["grid_export"]["kwh"]) if totals["grid_export"]["kwh"] > 0 else "",
        ])
        body = ("\ufeff" + output.getvalue()).encode("utf-8")
        filename = f"energia-diaria-{days}d-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}Z.csv"
        self.send_response(200)
        self.send_header("Content-Type", "text/csv; charset=utf-8")
        self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def tariff_history_csv(self) -> None:
        output = io.StringIO(newline="")
        writer = csv.writer(output, delimiter=";", lineterminator="\r\n")
        writer.writerow(["Fecha efectiva (UTC)", "Importación (EUR/kWh)", "Compensación de excedentes (EUR/kWh)"])
        for change in get_tariff_history():
            writer.writerow([
                change["effective_at"],
                str(change["import_eur_kwh"]).replace(".", ","),
                str(change["export_eur_kwh"]).replace(".", ","),
            ])
        body = ("\ufeff" + output.getvalue()).encode("utf-8")
        filename = f"historial-tarifas-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}Z.csv"
        self.send_response(200)
        self.send_header("Content-Type", "text/csv; charset=utf-8")
        self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def readings_payload(self, query: dict) -> None:
        if not self.validate_scalar_query(query, {"metric", "hours", "limit"}):
            return
        metric = query.get("metric", [""])[0]
        if metric not in HISTORICAL_METRICS:
            self.send_json({"error": "Métrica no válida", "metrics": list(HISTORICAL_METRICS)}, 400)
            return
        try:
            hours = int(query.get("hours", ["24"])[0])
        except ValueError:
            self.send_json({"error": "hours debe ser un número entero"}, 400)
            return
        if not 1 <= hours <= 24 * 30:
            self.send_json({"error": "hours debe estar entre 1 y 720"}, 400)
            return
        try:
            limit = int(query.get("limit", ["1200"])[0])
        except ValueError:
            self.send_json({"error": "limit debe ser un número entero"}, 400)
            return
        if not 1 <= limit <= 5000:
            self.send_json({"error": "limit debe estar entre 1 y 5000"}, 400)
            return
        readings, total_count, capacity_fallback_count = query_readings(metric, hours, limit)
        response = {
            "metric": metric,
            "hours": hours,
            "limit": limit,
            "total_count": total_count,
            "sampled": total_count > len(readings),
            "readings": readings,
        }
        if metric == "battery_energy":
            response["capacity_fallback_count"] = capacity_fallback_count
        self.send_json(response)

    def export_csv(self, query: dict) -> None:
        if not self.validate_scalar_query(query, {"metric", "hours", "all"}):
            return
        metric = query.get("metric", [""])[0]
        if metric not in HISTORICAL_METRICS:
            self.send_json({"error": "Métrica no válida", "metrics": list(HISTORICAL_METRICS)}, 400)
            return
        all_value = query.get("all", ["0"])[0].lower()
        if all_value not in ("0", "1", "false", "true"):
            self.send_json({"error": "all debe ser 0 o 1"}, 400)
            return
        all_history = all_value in ("1", "true")
        hours = 24
        if not all_history:
            try:
                hours = int(query.get("hours", ["24"])[0])
            except ValueError:
                self.send_json({"error": "hours debe ser un número entero"}, 400)
                return
            if not 1 <= hours <= 24 * 30:
                self.send_json({"error": "hours debe estar entre 1 y 720"}, 400)
                return

        period = "completo" if all_history else f"{hours}h"
        filename = f"historico-{metric}-{period}-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}Z.csv"
        chunks = self.csv_chunks(metric, hours, all_history)
        try:
            first_chunk = next(chunks)
        except (sqlite3.Error, OSError):
            chunks.close()
            self.send_json({"error": "No se pudo preparar la exportación CSV"}, 503)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/csv; charset=utf-8")
        self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            self.wfile.write(first_chunk)
            for chunk in chunks:
                self.wfile.write(chunk)
        except sqlite3.Error as error:
            print(f"HTTP: error durante la exportación CSV de {metric}: {error}", flush=True)
        except OSError as error:
            print(f"HTTP: conexión interrumpida durante la exportación CSV de {metric}: {error}", flush=True)
        finally:
            chunks.close()

    def csv_chunks(self, metric: str, hours: int, all_history: bool = False):
        cutoff_iso = None
        if not all_history:
            cutoff = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() - hours * 3600, timezone.utc)
            cutoff_iso = cutoff.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        connection = connect_database()
        try:
            output = io.StringIO(newline="")
            writer = csv.writer(output, delimiter=";", lineterminator="\r\n")
            header = ["Identificador", "Magnitud", "Valor", "Unidad", "Origen", "Fecha y hora (UTC)"]
            if metric == "battery_energy":
                header.extend(["Capacidad usada (kWh)", "Procedencia de capacidad"])
            writer.writerow(header)
            if metric in ("balance", "grid_import", "grid_export"):
                value_expression = {
                    "balance": "p.value - c.value",
                    "grid_import": "CASE WHEN p.value < c.value THEN c.value - p.value ELSE 0 END",
                    "grid_export": "CASE WHEN p.value > c.value THEN p.value - c.value ELSE 0 END",
                }[metric]
                time_filter = "" if all_history else " AND timestamp >= ?"
                query = f"""WITH production AS (
                             SELECT timestamp, AVG(value) AS value FROM readings
                             WHERE metric = 'production'{time_filter} GROUP BY timestamp
                           ), consumption AS (
                             SELECT timestamp, AVG(value) AS value FROM readings
                             WHERE metric = 'consumption'{time_filter} GROUP BY timestamp
                           )
                           SELECT '{metric}:' || p.timestamp AS event_id,
                                  {value_expression} AS value, 'kW' AS unit, 'derived' AS source,
                                  p.timestamp AS timestamp
                           FROM production AS p JOIN consumption AS c ON c.timestamp = p.timestamp
                           ORDER BY p.timestamp ASC, event_id ASC"""
                params = () if all_history else (cutoff_iso, cutoff_iso)
                cursor = connection.execute(query, params)
            elif metric == "battery_energy":
                time_filter = "" if all_history else " AND timestamp >= ?"
                capacity_kwh = current_battery_capacity_kwh()
                params = (capacity_kwh,) if all_history else (capacity_kwh, cutoff_iso)
                cursor = connection.execute(
                    f"""SELECT event_id, value * COALESCE(battery_capacity_kwh, ?) / 100 AS value,
                               'kWh' AS unit, source, timestamp,
                               COALESCE(battery_capacity_kwh, ?) AS capacity_kwh,
                               CASE WHEN battery_capacity_kwh IS NULL
                                    THEN 'configuración actual (estimada)' ELSE 'registrada' END AS capacity_source
                        FROM readings WHERE metric = 'battery'{time_filter}
                        ORDER BY timestamp ASC, event_id ASC""",
                    (capacity_kwh, *params),
                )
            else:
                if all_history:
                    cursor = connection.execute(
                        """SELECT event_id, value, unit, source, timestamp FROM readings
                           WHERE metric = ? ORDER BY timestamp ASC, event_id ASC""",
                        (metric,),
                    )
                else:
                    cursor = connection.execute(
                        """SELECT event_id, value, unit, source, timestamp FROM readings
                           WHERE metric = ? AND timestamp >= ? ORDER BY timestamp ASC, event_id ASC""",
                        (metric, cutoff_iso),
                    )
            yield ("\ufeff" + output.getvalue()).encode("utf-8")
            output.seek(0)
            output.truncate(0)
            while rows := cursor.fetchmany(500):
                for reading in rows:
                    row = [
                        self.csv_safe_text(reading["event_id"]),
                        HISTORICAL_METRICS[metric]["label"],
                        str(reading["value"]).replace(".", ","),
                        reading["unit"],
                        self.csv_safe_text(reading["source"]),
                        reading["timestamp"],
                    ]
                    if metric == "battery_energy":
                        row.extend([
                            str(reading["capacity_kwh"]).replace(".", ","),
                            reading["capacity_source"],
                        ])
                    writer.writerow(row)
                yield output.getvalue().encode("utf-8")
                output.seek(0)
                output.truncate(0)
        finally:
            connection.close()

    @staticmethod
    def csv_safe_text(value: str) -> str:
        if value.startswith(("\t", "\r", "\n")) or value.lstrip().startswith(("=", "+", "-", "@")):
            return "'" + value
        return value

    def serve_index(self) -> None:
        body = (BASE_DIR / "web" / "index.html").read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args) -> None:
        print(f"HTTP: {args[0]}", flush=True)


def handle_termination_signal(_signum, _frame) -> None:
    raise KeyboardInterrupt


def main() -> None:
    global _mqtt_client
    initialize_database()
    client = mqtt.Client(
        CallbackAPIVersion.VERSION2,
        client_id="central-energia-ingestor",
        clean_session=False,
        manual_ack=True,
    )
    _mqtt_client = client
    client.on_connect = mqtt_on_connect
    client.on_disconnect = mqtt_on_disconnect
    client.on_message = mqtt_on_message
    client.on_subscribe = mqtt_on_subscribe
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    server = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), DashboardHandler)
    retention_stop = threading.Event()
    retention_thread = None
    if DATA_RETENTION_DAYS:
        retention_thread = threading.Thread(
            target=retention_cleanup_worker,
            args=(retention_stop,),
            name="reading-retention",
            daemon=True,
        )
    print(f"Panel disponible en http://localhost:{HTTP_PORT}", flush=True)
    signal.signal(signal.SIGTERM, handle_termination_signal)
    try:
        if retention_thread is not None:
            retention_thread.start()
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        retention_stop.set()
        if retention_thread is not None and retention_thread.is_alive():
            retention_thread.join(timeout=5)
        client.disconnect()
        client.loop_stop()
        server.server_close()


if __name__ == "__main__":
    main()
