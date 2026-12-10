"""MQTT ingestion, SQLite history, and a small read-only HTTP API."""

from __future__ import annotations

import csv
import io
import json
import math
import os
import sqlite3
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion


BASE_DIR = Path(__file__).resolve().parent
DATABASE_PATH = Path(os.getenv("DATABASE_PATH", str(BASE_DIR / "data" / "energy.db")))
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
STALE_AFTER_SECONDS = int(os.getenv("STALE_AFTER_SECONDS", "20"))
DELAYED_AFTER_SECONDS = float(os.getenv("DELAYED_AFTER_SECONDS", "5"))
FUTURE_TOLERANCE_SECONDS = float(os.getenv("FUTURE_TOLERANCE_SECONDS", "5"))
METRICS = {
    "production": {"label": "Producción solar", "unit": "kW", "topic": "energy/production", "min": 0, "max": 30},
    "consumption": {"label": "Consumo de la vivienda", "unit": "kW", "topic": "energy/consumption", "min": 0, "max": 30},
    "battery": {"label": "Batería", "unit": "%", "topic": "energy/battery", "min": 0, "max": 100},
}
_mqtt_connected = False
_mqtt_lock = threading.Lock()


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


def initialize_database() -> None:
    with connect_database() as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute(
            """CREATE TABLE IF NOT EXISTS readings (
                event_id TEXT PRIMARY KEY,
                metric TEXT NOT NULL,
                value REAL NOT NULL,
                unit TEXT NOT NULL,
                source TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                received_at TEXT NOT NULL
            )"""
        )
        connection.execute(
            "CREATE INDEX IF NOT EXISTS idx_readings_metric_time ON readings(metric, timestamp)"
        )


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
    payload = json.loads(raw_payload.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("el mensaje debe ser un objeto JSON")
    event_id = payload.get("event_id")
    value = payload.get("value")
    unit = payload.get("unit")
    source = payload.get("source")
    if not isinstance(event_id, str) or not event_id or len(event_id) > 100:
        raise ValueError("event_id no válido")
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("value debe ser un número finito")
    definition = METRICS[metric]
    if not definition["min"] <= value <= definition["max"]:
        raise ValueError(f"value fuera del rango {definition['min']}–{definition['max']} {definition['unit']}")
    if unit != METRICS[metric]["unit"]:
        raise ValueError("la unidad no coincide con la magnitud")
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
    with connect_database() as connection:
        cursor = connection.execute(
            """INSERT OR IGNORE INTO readings
               (event_id, metric, value, unit, source, timestamp, received_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (event_id, metric, float(value), unit, source, timestamp, received_at),
        )
    return cursor.rowcount == 1, delay_seconds


def mqtt_on_connect(client, userdata, flags, reason_code, properties) -> None:
    global _mqtt_connected
    with _mqtt_lock:
        _mqtt_connected = not reason_code.is_failure
    if reason_code.is_failure:
        print(f"MQTT: conexión rechazada ({reason_code})", flush=True)
        return
    print("MQTT: conectado al broker", flush=True)
    client.subscribe("energy/+", qos=1)


def mqtt_on_disconnect(client, userdata, disconnect_flags, reason_code, properties) -> None:
    global _mqtt_connected
    with _mqtt_lock:
        _mqtt_connected = False
    print(f"MQTT: conexión interrumpida ({reason_code})", flush=True)


def mqtt_on_message(client, userdata, message) -> None:
    INGESTION_STATS.message_received()
    try:
        inserted, delay_seconds = store_message(message.topic, message.payload)
        if inserted:
            INGESTION_STATS.message_stored(delay_seconds)
        else:
            INGESTION_STATS.message_duplicated(delay_seconds)
    except sqlite3.Error as error:
        INGESTION_STATS.storage_error()
        print(f"MQTT: error al guardar {message.topic}: {error}", flush=True)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError, OverflowError) as error:
        INGESTION_STATS.message_invalid()
        print(f"MQTT: lectura descartada en {message.topic}: {error}", flush=True)


def query_readings(metric: str, hours: int, limit: int) -> list[dict]:
    # All stored timestamps are canonical UTC strings, so the ISO comparison sorts correctly.
    cutoff = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() - hours * 3600, timezone.utc)
    cutoff_iso = cutoff.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    with connect_database() as connection:
        if limit <= 1:
            rows = connection.execute(
                """SELECT event_id, metric, value, unit, source, timestamp FROM readings
                   WHERE metric = ? AND timestamp >= ? ORDER BY timestamp DESC, event_id DESC LIMIT 1""",
                (metric, cutoff_iso),
            ).fetchall()
        else:
            rows = connection.execute(
                """WITH numbered AS (
                     SELECT event_id, metric, value, unit, source, timestamp,
                            ROW_NUMBER() OVER (ORDER BY timestamp ASC, event_id ASC) AS sequence,
                            COUNT(*) OVER () AS total
                     FROM readings
                     WHERE metric = ? AND timestamp >= ?
                   ), bucketed AS (
                     SELECT event_id, metric, value, unit, source, timestamp, sequence,
                            ROW_NUMBER() OVER (
                              PARTITION BY CASE
                                WHEN total <= ? THEN sequence
                                ELSE CAST((sequence - 1) * (? - 1) / (total - 1) AS INTEGER)
                              END
                              ORDER BY sequence ASC
                            ) AS bucket_position
                     FROM numbered
                   )
                   SELECT event_id, metric, value, unit, source, timestamp FROM bucketed
                   WHERE bucket_position = 1
                   ORDER BY timestamp ASC, event_id ASC""",
                (metric, cutoff_iso, limit, limit),
            ).fetchall()
    return [dict(row) for row in rows]


class DashboardHandler(BaseHTTPRequestHandler):
    def send_json(self, data: object, status: int = 200) -> None:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/api/status":
            self.send_json(self.status_payload())
        elif parsed.path == "/api/readings":
            self.readings_payload(parse_qs(parsed.query))
        elif parsed.path == "/api/export.csv":
            self.export_csv(parse_qs(parsed.query))
        elif parsed.path == "/" or parsed.path == "/index.html":
            self.serve_index()
        else:
            self.send_json({"error": "No encontrado"}, 404)

    def status_payload(self) -> dict:
        now = datetime.now(timezone.utc)
        with connect_database() as connection:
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
        return {
            "mqtt_connected": connected,
            "sources": sources,
            "ingestion": INGESTION_STATS.snapshot(),
            "stale_after_seconds": STALE_AFTER_SECONDS,
            "server_time": now.isoformat(timespec="seconds").replace("+00:00", "Z"),
        }

    def readings_payload(self, query: dict) -> None:
        metric = query.get("metric", [""])[0]
        if metric not in METRICS:
            self.send_json({"error": "Métrica no válida", "metrics": list(METRICS)}, 400)
            return
        try:
            hours = min(24 * 7, max(1, int(query.get("hours", ["24"])[0])))
        except ValueError:
            self.send_json({"error": "hours debe ser un número entero"}, 400)
            return
        try:
            limit = min(5000, max(1, int(query.get("limit", ["1200"])[0])))
        except ValueError:
            self.send_json({"error": "limit debe ser un número entero"}, 400)
            return
        self.send_json({"metric": metric, "hours": hours, "readings": query_readings(metric, hours, limit)})

    def export_csv(self, query: dict) -> None:
        metric = query.get("metric", [""])[0]
        if metric not in METRICS:
            self.send_json({"error": "Métrica no válida", "metrics": list(METRICS)}, 400)
            return
        try:
            hours = min(24 * 7, max(1, int(query.get("hours", ["24"])[0])))
        except ValueError:
            self.send_json({"error": "hours debe ser un número entero"}, 400)
            return

        output = io.StringIO(newline="")
        writer = csv.writer(output, delimiter=";", lineterminator="\r\n")
        writer.writerow(["Identificador", "Magnitud", "Valor", "Unidad", "Origen", "Fecha y hora (UTC)"])
        # A week at the simulator's three-second interval is about 202,000 readings per metric.
        for reading in query_readings(metric, hours, 500000):
            writer.writerow([
                self.csv_safe_text(reading["event_id"]),
                METRICS[metric]["label"],
                str(reading["value"]).replace(".", ","),
                reading["unit"],
                self.csv_safe_text(reading["source"]),
                reading["timestamp"],
            ])
        body = ("\ufeff" + output.getvalue()).encode("utf-8")
        filename = f"historico-{metric}-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}Z.csv"
        self.send_response(200)
        self.send_header("Content-Type", "text/csv; charset=utf-8")
        self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    @staticmethod
    def csv_safe_text(value: str) -> str:
        if value.startswith(("=", "+", "-", "@", "\t", "\r")):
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


def main() -> None:
    initialize_database()
    client = mqtt.Client(CallbackAPIVersion.VERSION2, client_id="central-energia-ingestor")
    client.on_connect = mqtt_on_connect
    client.on_disconnect = mqtt_on_disconnect
    client.on_message = mqtt_on_message
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    server = ThreadingHTTPServer(("0.0.0.0", 8000), DashboardHandler)
    print("Panel disponible en http://localhost:8000", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        client.disconnect()
        client.loop_stop()
        server.server_close()


if __name__ == "__main__":
    main()
