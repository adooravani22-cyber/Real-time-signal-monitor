"""SQLite persistence layer for sensor readings and alerts."""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path

from src.models import Alert, ProcessedReading


class DatabaseError(RuntimeError):
    """Raised when a database operation fails."""


class SignalDatabase:
    """Manages SQLite storage for processed readings and threshold alerts."""

    def __init__(self, db_path: str | Path = "signal_monitor.db") -> None:
        self._db_path = str(db_path)
        self._lock = threading.RLock()
        try:
            self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
            self._conn.row_factory = sqlite3.Row
            self._create_tables()
        except sqlite3.Error as exc:
            raise DatabaseError(f"Failed to initialize database at {self._db_path!r}: {exc}") from exc

    def _create_tables(self) -> None:
        """Create required tables if they do not already exist."""
        try:
            with self._conn:
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS readings (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        sensor_id TEXT NOT NULL,
                        timestamp TEXT NOT NULL,
                        raw_value REAL NOT NULL,
                        filtered_value REAL NOT NULL
                    )
                    """
                )
                self._conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS alerts (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        sensor_id TEXT NOT NULL,
                        timestamp TEXT NOT NULL,
                        alert_type TEXT NOT NULL,
                        value REAL NOT NULL,
                        threshold REAL NOT NULL
                    )
                    """
                )
        except sqlite3.Error as exc:
            raise DatabaseError(f"Failed to create database tables: {exc}") from exc

    def insert_reading(self, reading: ProcessedReading) -> None:
        """Insert a processed reading using a parameterised SQL query."""
        with self._lock:
            try:
                with self._conn:
                    self._conn.execute(
                        """
                        INSERT INTO readings (sensor_id, timestamp, raw_value, filtered_value)
                        VALUES (?, ?, ?, ?)
                        """,
                        (
                            reading.sensor_id,
                            reading.timestamp,
                            reading.raw_value,
                            reading.filtered_value,
                        ),
                    )
            except sqlite3.Error as exc:
                raise DatabaseError(f"Failed to insert reading: {exc}") from exc

    def insert_alert(self, alert: Alert) -> None:
        """Insert a threshold alert using a parameterised SQL query."""
        with self._lock:
            try:
                with self._conn:
                    self._conn.execute(
                        """
                        INSERT INTO alerts (sensor_id, timestamp, alert_type, value, threshold)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            alert.sensor_id,
                            alert.timestamp,
                            alert.alert_type,
                            alert.value,
                            alert.threshold,
                        ),
                    )
            except sqlite3.Error as exc:
                raise DatabaseError(f"Failed to insert alert: {exc}") from exc

    def fetch_readings(self, limit: int | None = None) -> list[ProcessedReading]:
        """Fetch stored readings ordered by insertion."""
        with self._lock:
            try:
                query = "SELECT sensor_id, timestamp, raw_value, filtered_value FROM readings ORDER BY id ASC"
                params: tuple[int, ...] = ()
                if limit is not None:
                    query += " LIMIT ?"
                    params = (limit,)
                cursor = self._conn.execute(query, params)
                return [
                    ProcessedReading(
                        sensor_id=row["sensor_id"],
                        timestamp=row["timestamp"],
                        raw_value=float(row["raw_value"]),
                        filtered_value=float(row["filtered_value"]),
                    )
                    for row in cursor.fetchall()
                ]
            except sqlite3.Error as exc:
                raise DatabaseError(f"Failed to fetch readings: {exc}") from exc

    def fetch_recent_readings(
        self,
        limit: int = 200,
        sensor_id: str | None = None,
    ) -> list[ProcessedReading]:
        """Fetch the most recent readings in chronological order."""
        with self._lock:
            try:
                if sensor_id is not None:
                    query = """
                        SELECT sensor_id, timestamp, raw_value, filtered_value
                        FROM (
                            SELECT id, sensor_id, timestamp, raw_value, filtered_value
                            FROM readings
                            WHERE sensor_id = ?
                            ORDER BY id DESC
                            LIMIT ?
                        )
                        ORDER BY id ASC
                    """
                    params: tuple[object, ...] = (sensor_id, limit)
                else:
                    query = """
                        SELECT sensor_id, timestamp, raw_value, filtered_value
                        FROM (
                            SELECT id, sensor_id, timestamp, raw_value, filtered_value
                            FROM readings
                            ORDER BY id DESC
                            LIMIT ?
                        )
                        ORDER BY id ASC
                    """
                    params = (limit,)
                cursor = self._conn.execute(query, params)
                return [
                    ProcessedReading(
                        sensor_id=row["sensor_id"],
                        timestamp=row["timestamp"],
                        raw_value=float(row["raw_value"]),
                        filtered_value=float(row["filtered_value"]),
                    )
                    for row in cursor.fetchall()
                ]
            except sqlite3.Error as exc:
                raise DatabaseError(f"Failed to fetch recent readings: {exc}") from exc

    def fetch_alerts(self, limit: int | None = None) -> list[Alert]:
        """Fetch stored alerts ordered by insertion."""
        with self._lock:
            try:
                query = "SELECT sensor_id, timestamp, alert_type, value, threshold FROM alerts ORDER BY id ASC"
                params: tuple[int, ...] = ()
                if limit is not None:
                    query += " LIMIT ?"
                    params = (limit,)
                cursor = self._conn.execute(query, params)
                return [
                    Alert(
                        sensor_id=row["sensor_id"],
                        timestamp=row["timestamp"],
                        alert_type=row["alert_type"],
                        value=float(row["value"]),
                        threshold=float(row["threshold"]),
                    )
                    for row in cursor.fetchall()
                ]
            except sqlite3.Error as exc:
                raise DatabaseError(f"Failed to fetch alerts: {exc}") from exc

    def fetch_recent_alerts(
        self,
        limit: int = 50,
        sensor_id: str | None = None,
    ) -> list[Alert]:
        """Fetch the most recent alerts in chronological order."""
        with self._lock:
            try:
                if sensor_id is not None:
                    query = """
                        SELECT sensor_id, timestamp, alert_type, value, threshold
                        FROM (
                            SELECT id, sensor_id, timestamp, alert_type, value, threshold
                            FROM alerts
                            WHERE sensor_id = ?
                            ORDER BY id DESC
                            LIMIT ?
                        )
                        ORDER BY id ASC
                    """
                    params: tuple[object, ...] = (sensor_id, limit)
                else:
                    query = """
                        SELECT sensor_id, timestamp, alert_type, value, threshold
                        FROM (
                            SELECT id, sensor_id, timestamp, alert_type, value, threshold
                            FROM alerts
                            ORDER BY id DESC
                            LIMIT ?
                        )
                        ORDER BY id ASC
                    """
                    params = (limit,)
                cursor = self._conn.execute(query, params)
                return [
                    Alert(
                        sensor_id=row["sensor_id"],
                        timestamp=row["timestamp"],
                        alert_type=row["alert_type"],
                        value=float(row["value"]),
                        threshold=float(row["threshold"]),
                    )
                    for row in cursor.fetchall()
                ]
            except sqlite3.Error as exc:
                raise DatabaseError(f"Failed to fetch recent alerts: {exc}") from exc

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        with self._lock:
            try:
                self._conn.close()
            except sqlite3.Error as exc:
                raise DatabaseError(f"Failed to close database: {exc}") from exc
