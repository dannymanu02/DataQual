"""Local, atomic SQLite result storage and idempotent incident creation."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from dataqual.checkpoints import Checkpoint, CheckpointConflict, StreamConfigurationError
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
            CREATE TABLE IF NOT EXISTS streams (
                stream_id TEXT PRIMARY KEY, configuration TEXT NOT NULL,
                revision INTEGER NOT NULL DEFAULT 0, position TEXT
            );
        """)

    def save(self, result: ValidationResult) -> None:
        self._require_idle()
        with self._connection:
            self._save(result)

    def _save(self, result: ValidationResult) -> None:
        """Save inside the caller's transaction; never commit independently."""
        key = (
            result.source,
            result.dataset,
            result.event_id,
            result.contract,
            result.contract_version,
        )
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

    def bind_stream(self, stream_id: str, configuration: dict) -> None:
        self._require_idle()
        if not isinstance(stream_id, str) or not stream_id.strip():
            raise ValueError("stream_id must be nonempty")
        encoded = json.dumps(configuration, sort_keys=True, allow_nan=False)
        with self._connection:
            self._connection.execute(
                "INSERT OR IGNORE INTO streams (stream_id, configuration) VALUES (?, ?)",
                (stream_id, encoded),
            )
            existing = self._connection.execute(
                "SELECT configuration FROM streams WHERE stream_id = ?",
                (stream_id,),
            ).fetchone()[0]
            if existing != encoded:
                raise StreamConfigurationError(
                    "Stream source/contracts changed; use a new stream_id for an explicit replay"
                )

    def checkpoint(self, stream_id: str) -> Checkpoint:
        row = self._connection.execute(
            "SELECT revision, position FROM streams WHERE stream_id = ?",
            (stream_id,),
        ).fetchone()
        if row is None:
            raise KeyError(f"Unknown stream: {stream_id}")
        return Checkpoint(row[0], json.loads(row[1]) if row[1] is not None else None)

    def commit_delivery(
        self,
        stream_id: str,
        expected_revision: int,
        position: dict,
        results: Sequence[ValidationResult],
    ) -> Checkpoint:
        self._require_idle()
        with self._connection:
            checkpoint = self._advance_checkpoint(stream_id, expected_revision, position)
            for result in results:
                self._save(result)
        return checkpoint

    def _require_idle(self) -> None:
        if self._connection.in_transaction:
            raise RuntimeError("Nested store transactions are not supported")

    def _advance_checkpoint(
        self,
        stream_id: str,
        expected_revision: int,
        position: dict,
    ) -> Checkpoint:
        """Advance inside an existing transaction; caller owns commit/rollback."""
        if not isinstance(position, dict):
            raise TypeError("Checkpoint position must be a JSON object")
        encoded = json.dumps(position, sort_keys=True, allow_nan=False)
        cursor = self._connection.execute(
            """UPDATE streams SET revision = revision + 1, position = ?
                   WHERE stream_id = ? AND revision = ?""",
            (encoded, stream_id, expected_revision),
        )
        if cursor.rowcount != 1:
            raise CheckpointConflict("Checkpoint changed or stream is not registered")
        return Checkpoint(expected_revision + 1, json.loads(encoded))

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
