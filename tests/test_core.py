from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import app
import maintenance
import simulator
from config_utils import bounded_env_int, reject_duplicate_json_keys


class ConfigUtilsTests(unittest.TestCase):
    def test_rejects_duplicate_json_keys(self) -> None:
        with self.assertRaisesRegex(ValueError, "clave JSON duplicada"):
            json.loads('{"metric":"battery","metric":"production"}', object_pairs_hook=reject_duplicate_json_keys)

    def test_bounded_integer_environment_value(self) -> None:
        with patch.dict("os.environ", {"TEST_LIMIT": "12"}):
            self.assertEqual(bounded_env_int("TEST_LIMIT", "0", 0, 20), 12)
        with patch.dict("os.environ", {"TEST_LIMIT": "21"}):
            with self.assertRaisesRegex(ValueError, "entre 0 y 20"):
                bounded_env_int("TEST_LIMIT", "0", 0, 20)


class AppDatabaseTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.original_database_path = app.DATABASE_PATH
        self.original_control = dict(app.SIMULATOR_CONTROL)
        self.original_tariffs = dict(app.TARIFF_SETTINGS)
        self.original_tariff_history = list(app.TARIFF_HISTORY)
        app.DATABASE_PATH = Path(self.temporary_directory.name) / "energy.sqlite"
        app.initialize_database()

    def tearDown(self) -> None:
        app.DATABASE_PATH = self.original_database_path
        with app._simulator_control_lock:
            app.SIMULATOR_CONTROL.clear()
            app.SIMULATOR_CONTROL.update(self.original_control)
        with app._tariff_lock:
            app.TARIFF_SETTINGS.clear()
            app.TARIFF_SETTINGS.update(self.original_tariffs)
            app.TARIFF_HISTORY[:] = self.original_tariff_history
        self.temporary_directory.cleanup()

    @staticmethod
    def payload(metric: str, value: float, timestamp: datetime, **fields: object) -> bytes:
        payload = {
            "event_id": fields.pop("event_id", f"{metric}-{timestamp.timestamp()}"),
            "timestamp": timestamp.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "source": "test-source",
            "value": value,
            "unit": {"production": "kW", "consumption": "kW", "battery": "%"}[metric],
            **fields,
        }
        return json.dumps(payload).encode("utf-8")

    def store(self, metric: str, value: float, timestamp: datetime, **fields: object) -> tuple[bool, float]:
        topic = app.METRICS[metric]["topic"]
        return app.store_message(topic, self.payload(metric, value, timestamp, **fields))

    def test_existing_database_migrates_battery_capacity_column(self) -> None:
        old_path = Path(self.temporary_directory.name) / "old.sqlite"
        with closing(sqlite3.connect(old_path)) as connection:
            connection.execute(
                """CREATE TABLE readings (
                     event_id TEXT PRIMARY KEY, metric TEXT NOT NULL, value REAL NOT NULL,
                     unit TEXT NOT NULL, source TEXT NOT NULL, timestamp TEXT NOT NULL,
                     received_at TEXT NOT NULL
                   )"""
            )
        app.DATABASE_PATH = old_path

        app.initialize_database()

        with app.database_connection() as connection:
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(readings)")}
        self.assertIn("battery_capacity_kwh", columns)

    def test_store_message_is_idempotent_and_records_battery_capacity(self) -> None:
        now = datetime.now(timezone.utc) - timedelta(seconds=1)
        message = self.payload("battery", 62.5, now, event_id="same-event", battery_capacity_kwh=12.5)

        first_inserted, _ = app.store_message("energy/battery", message)
        second_inserted, _ = app.store_message("energy/battery", message)

        self.assertTrue(first_inserted)
        self.assertFalse(second_inserted)
        with app.database_connection() as connection:
            row = connection.execute(
                "SELECT value, battery_capacity_kwh FROM readings WHERE event_id = ?", ("same-event",)
            ).fetchone()
        self.assertEqual(row["value"], 62.5)
        self.assertEqual(row["battery_capacity_kwh"], 12.5)

    def test_store_message_uses_current_capacity_when_older_producer_omits_it(self) -> None:
        with app._simulator_control_lock:
            app.SIMULATOR_CONTROL["battery_capacity_kwh"] = 18.0
        now = datetime.now(timezone.utc) - timedelta(seconds=1)

        self.store("battery", 50, now, event_id="legacy-producer")

        with app.database_connection() as connection:
            row = connection.execute(
                "SELECT battery_capacity_kwh FROM readings WHERE event_id = ?", ("legacy-producer",)
            ).fetchone()
        self.assertEqual(row["battery_capacity_kwh"], 18.0)

    def test_store_message_rejects_invalid_battery_capacity(self) -> None:
        now = datetime.now(timezone.utc) - timedelta(seconds=1)
        for value in (True, 0, 1001, float("nan"), "15"):
            with self.subTest(capacity=value):
                with self.assertRaises(ValueError):
                    self.store("battery", 50, now, event_id=f"bad-{value}", battery_capacity_kwh=value)

    def test_battery_energy_query_exposes_capacity_and_legacy_fallback(self) -> None:
        now = datetime.now(timezone.utc)
        self.store("battery", 50, now - timedelta(seconds=10), event_id="snapshotted", battery_capacity_kwh=10.0)
        legacy_time = (now - timedelta(seconds=20)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        with app.database_connection() as connection:
            connection.execute(
                """INSERT INTO readings
                   (event_id, metric, value, unit, source, timestamp, received_at, battery_capacity_kwh)
                   VALUES (?, 'battery', ?, '%', 'legacy', ?, ?, NULL)""",
                ("legacy", 80.0, legacy_time, legacy_time),
            )

        readings, total, fallback_count = app.query_readings("battery_energy", 24, 5000)

        self.assertEqual(total, 2)
        self.assertEqual(fallback_count, 1)
        by_id = {reading["event_id"]: reading for reading in readings}
        self.assertEqual(by_id["snapshotted"]["value"], 5.0)
        self.assertFalse(by_id["snapshotted"]["capacity_fallback"])
        self.assertEqual(by_id["snapshotted"]["capacity_kwh"], 10.0)
        self.assertEqual(by_id["legacy"]["capacity_kwh"], app.current_battery_capacity_kwh())
        self.assertTrue(by_id["legacy"]["capacity_fallback"])

    def test_reading_sampling_preserves_count_and_order(self) -> None:
        now = datetime.now(timezone.utc)
        for index in range(6):
            self.store(
                "production",
                index + 1,
                now - timedelta(minutes=6 - index),
                event_id=f"production-{index}",
            )

        for limit in (1, 2, 3, 4, 5000):
            with self.subTest(limit=limit):
                readings, total, _ = app.query_readings("production", 2, limit)
                self.assertEqual(total, 6)
                self.assertLessEqual(len(readings), limit)
                if limit > 1:
                    timestamps = [reading["timestamp"] for reading in readings]
                    self.assertEqual(timestamps, sorted(timestamps))

    def test_derived_readings_match_production_and_consumption_by_timestamp(self) -> None:
        now = datetime.now(timezone.utc)
        production = (1.0, 2.0, 0.5)
        consumption = (2.0, 1.0, 2.5)
        for index, (solar, home) in enumerate(zip(production, consumption)):
            timestamp = now - timedelta(seconds=90 - index * 30)
            self.store("production", solar, timestamp, event_id=f"solar-{index}")
            self.store("consumption", home, timestamp, event_id=f"home-{index}")

        expected = {
            "balance": [-1.0, 1.0, -2.0],
            "grid_import": [1.0, 0.0, 2.0],
            "grid_export": [0.0, 1.0, 0.0],
        }
        for metric, values in expected.items():
            with self.subTest(metric=metric):
                readings, total, _ = app.query_readings(metric, 24, 5000)
                self.assertEqual(total, 3)
                self.assertEqual([reading["value"] for reading in readings], values)

    def test_energy_integration_uses_trapezoid_and_reports_coverage(self) -> None:
        now = datetime.now(timezone.utc)
        self.store("production", 1.0, now - timedelta(seconds=120), event_id="power-start")
        self.store("production", 1.0, now - timedelta(seconds=60), event_id="power-end")

        result = app.calculate_energy("production")

        self.assertEqual(result["kwh"], 0.017)
        self.assertEqual(result["covered_minutes"], 1.0)
        self.assertEqual(result["coverage_percent"], 0.1)
        self.assertEqual(result["reading_count"], 2)

    def test_retention_deletes_only_rows_older_than_limit_and_margin(self) -> None:
        now = datetime.now(timezone.utc)
        self.store("production", 1.0, now - timedelta(days=3), event_id="expired")
        self.store("production", 1.0, now - timedelta(hours=1), event_id="recent")

        with patch.object(app, "DATA_RETENTION_DAYS", 1):
            deleted = app.prune_expired_readings()

        with app.database_connection() as connection:
            remaining = {
                row["event_id"] for row in connection.execute("SELECT event_id FROM readings")
            }
        self.assertEqual(deleted, 1)
        self.assertEqual(remaining, {"recent"})

    def test_simulator_config_validates_drop_interval(self) -> None:
        config = app.DashboardHandler.apply_simulator_config({"drop_every": 5})
        self.assertEqual(config["drop_every"], 5)
        with self.assertRaisesRegex(ValueError, "drop_every"):
            app.DashboardHandler.apply_simulator_config({"drop_every": -1})


class EnergyMathTests(unittest.TestCase):
    def test_split_balance_energy_handles_sign_crossing(self) -> None:
        imported, exported = app.split_balance_energy(2.0, -2.0, 3600)
        self.assertAlmostEqual(imported, 0.5)
        self.assertAlmostEqual(exported, 0.5)

    def test_simulator_keeps_battery_within_configured_limits(self) -> None:
        original_cloud = simulator.cloud_cover_level
        original_variation = simulator.household_variation
        simulator.cloud_cover_level = 0.82
        simulator.household_variation = 0.0
        try:
            readings, battery = simulator.make_readings(
                50.0,
                solar_peak_kw=0,
                battery_capacity_kwh=10,
                battery_min_soc_percent=20,
                battery_max_soc_percent=80,
                elapsed_seconds=3600,
            )
        finally:
            simulator.cloud_cover_level = original_cloud
            simulator.household_variation = original_variation
        self.assertEqual(readings["production"], 0)
        self.assertGreaterEqual(battery, 20)
        self.assertLessEqual(battery, 80)

    def test_simulator_battery_state_survives_reload(self) -> None:
        original_path = simulator.STATE_PATH
        with tempfile.TemporaryDirectory() as directory:
            simulator.STATE_PATH = Path(directory) / "state" / "battery.json"
            try:
                simulator.save_battery_state(42.25)
                self.assertAlmostEqual(simulator.load_battery_state(), 42.25)
            finally:
                simulator.STATE_PATH = original_path


class MaintenanceTests(unittest.TestCase):
    def test_integrity_check_accepts_a_valid_database(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "valid.sqlite"
            with closing(sqlite3.connect(database)) as connection:
                with connection:
                    connection.execute("CREATE TABLE readings (value INTEGER)")
            with redirect_stdout(StringIO()):
                self.assertEqual(maintenance.check_database(database), 0)

    def test_online_backup_is_complete_and_refuses_to_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source.sqlite"
            destination = Path(directory) / "backups" / "copy.sqlite"
            with closing(sqlite3.connect(source)) as connection:
                with connection:
                    connection.execute("CREATE TABLE readings (value INTEGER)")
                    connection.execute("INSERT INTO readings VALUES (42)")

            maintenance.backup_database(source, destination)

            with closing(sqlite3.connect(destination)) as connection:
                self.assertEqual(connection.execute("SELECT value FROM readings").fetchone()[0], 42)
            with redirect_stdout(StringIO()):
                self.assertEqual(maintenance.check_database(destination), 0)
            with self.assertRaises(FileExistsError):
                maintenance.backup_database(source, destination)


if __name__ == "__main__":
    unittest.main()
