"""Local, atomic SQLite result storage and idempotent incident creation."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Protocol

from dataqual.models import ValidationResult


class ResultStore(Protocol):
    def save(self, result: ValidationResult) -> None: ...


class SQLiteStore:
    """One thread per instance. No raw records are stored.

    Replay identity is (source, dataset, event_id, contract, contract_version).
    Give each new observation a new event ID and bump versions when rules change.
    """

    def __init__(self, path: str | Path = ":memory:") -> None:
        self._connection = sqlite3.connect(str(path))
        self._connection.row_factory = sqlite3.Row
        self._connection.executescript("""
            CREATE TABLE IF NOT EXISTS results (
                source TEXT NOT NULL, dataset TEXT NOT NULL, event_id TEXT NOT NULL,
                contract TEXT NOT NULL, contract_version TEXT NOT NULL,
                status TEXT NOT NULL, evaluated_at TEXT NOT NULL, result_json TEXT NOT NULL,
                PRIMARY KEY (source, dataset, event_id, contract, contract_version)
            );
            CREATE TABLE IF NOT EXISTS incidents (
                id INTEGER PRIMARY KEY, source TEXT NOT NULL, dataset TEXT NOT NULL,
                event_id TEXT NOT NULL, contract TEXT NOT NULL, contract_version TEXT NOT NULL,
                rule_id TEXT NOT NULL, code TEXT NOT NULL, message TEXT NOT NULL,
                field TEXT, severity TEXT NOT NULL, detected_at TEXT NOT NULL,
                UNIQUE (source, dataset, event_id, contract, contract_version, rule_id)
            );
        """)

    def save(self, result: ValidationResult) -> None:
        key = (
            result.source,
            result.dataset,
            result.event_id,
            result.contract,
            result.contract_version,
        )
        with self._connection:
            cursor = self._connection.execute(
                "INSERT OR IGNORE INTO results VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    *key,
                    result.status,
                    result.evaluated_at.isoformat(),
                    json.dumps(result.to_dict()),
                ),
            )
            if cursor.rowcount == 0:
                return
            for violation in result.violations:
                self._connection.execute(
                    """INSERT INTO incidents
                    (source, dataset, event_id, contract, contract_version, rule_id, code,
                     message, field, severity, detected_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        *key,
                        violation.rule_id,
                        violation.code,
                        violation.message,
                        violation.field,
                        violation.severity,
                        result.evaluated_at.isoformat(),
                    ),
                )

    def incidents(self, *, contract: str | None = None, limit: int = 100) -> list[dict]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")
        query = "SELECT * FROM incidents"
        params: list = []
        if contract is not None:
            query += " WHERE contract = ?"
            params.append(contract)
        query += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        return [dict(row) for row in self._connection.execute(query, params)]

    def results(self, *, limit: int = 100) -> list[dict]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")
        rows = self._connection.execute(
            "SELECT result_json FROM results ORDER BY rowid DESC LIMIT ?",
            (limit,),
        )
        return [json.loads(row[0]) for row in rows]

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> SQLiteStore:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
