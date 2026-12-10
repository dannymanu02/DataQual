"""Opt-in stateful validation with transactional SQLite state and incident lifecycle."""

from __future__ import annotations

import json
from dataclasses import asdict, replace
from datetime import UTC, datetime

from dataqual.checkpoints import Checkpoint, Delivery, StreamConfigurationError
from dataqual.contracts import Contract
from dataqual.engine import DataQual, evaluate_rules
from dataqual.identity import fingerprint, record_key
from dataqual.models import DataEvent, ValidationResult, Violation
from dataqual.rules import Unique
from dataqual.storage import SQLiteStore


class EventConflictError(ValueError):
    """An event ID was reused with different data or ordering information."""


class SequenceConflictError(ValueError):
    """Two different events claimed the same sequence for a record."""


class StatefulDataQual(DataQual):
    """Stateful, per-consumer/source validation. Requires explicit keys and sequences.

    Stores typed hashes of keys/unique values, row diagnostics, ordering state and
    incident history. Full records are not retained. Hashes are not encryption.
    """

    supports_state = True
    supports_readiness = False

    def __init__(self, *, store: SQLiteStore) -> None:
        if not isinstance(store, SQLiteStore):
            raise TypeError("StatefulDataQual currently requires SQLiteStore")
        super().__init__(store=store)
        self._db = store._connection
        if self._db.in_transaction:
            raise RuntimeError("Initialize StatefulDataQual outside an active transaction")
        self._db.executescript("""
            CREATE TABLE IF NOT EXISTS state_namespaces (
                id INTEGER PRIMARY KEY, source TEXT NOT NULL, dataset TEXT NOT NULL,
                contract TEXT NOT NULL, version TEXT NOT NULL, configuration TEXT NOT NULL,
                record_count INTEGER NOT NULL DEFAULT 0 CHECK (record_count >= 0),
                UNIQUE(source, dataset, contract, version)
            );
            CREATE TABLE IF NOT EXISTS state_records (
                namespace INTEGER NOT NULL, key_hash TEXT NOT NULL, sequence INTEGER NOT NULL,
                deleted INTEGER NOT NULL, violations TEXT NOT NULL,
                PRIMARY KEY(namespace, key_hash)
            );
            CREATE TABLE IF NOT EXISTS state_unique_values (
                namespace INTEGER NOT NULL, key_hash TEXT NOT NULL,
                rule_id TEXT NOT NULL, value_hash TEXT NOT NULL,
                PRIMARY KEY(namespace, key_hash, rule_id)
            );
            CREATE INDEX IF NOT EXISTS state_unique_lookup
                ON state_unique_values(namespace, rule_id, value_hash);
            CREATE TABLE IF NOT EXISTS state_events (
                namespace INTEGER NOT NULL, event_id TEXT NOT NULL,
                fingerprint TEXT NOT NULL, result_json TEXT NOT NULL,
                PRIMARY KEY(namespace, event_id)
            );
            CREATE TABLE IF NOT EXISTS state_incidents (
                id INTEGER PRIMARY KEY, namespace INTEGER NOT NULL, key_hash TEXT NOT NULL,
                rule_id TEXT NOT NULL, code TEXT NOT NULL, message TEXT NOT NULL,
                field TEXT, severity TEXT NOT NULL,
                opened_event_id TEXT NOT NULL, opened_at TEXT NOT NULL,
                last_event_id TEXT NOT NULL, last_seen TEXT NOT NULL,
                resolved_event_id TEXT, resolved_at TEXT
            );
            CREATE UNIQUE INDEX IF NOT EXISTS state_open_issue
                ON state_incidents(namespace, key_hash, rule_id) WHERE resolved_at IS NULL;
        """)

    def register(self, contract: Contract) -> None:
        if contract.partition_by is not None and not self.supports_readiness:
            raise ValueError("Partitioned contracts require ReadinessDataQual")
        if contract.key is None:
            raise ValueError("Stateful contracts require key=('record_id',)")
        super().register(contract)

    def evaluate(self, event: DataEvent) -> tuple[ValidationResult, ...]:
        raise RuntimeError("Stateful validation must use process() or Monitor for atomic state")

    def process(self, event: DataEvent) -> tuple[ValidationResult, ...]:
        self.store._require_idle()
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            return self._apply(event)

    def process_delivery(
        self,
        delivery: Delivery,
        *,
        store: SQLiteStore,
        stream_id: str,
        expected_revision: int,
    ) -> tuple[Checkpoint, tuple[ValidationResult, ...]]:
        if store is not self.store:
            raise ValueError("Stateful monitoring must use the engine's SQLiteStore")
        self.store._require_idle()
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            checkpoint = store._advance_checkpoint(stream_id, expected_revision, delivery.position)
            results = () if delivery.event is None else self._apply(delivery.event)
            if delivery.event is not None and not results:
                raise ValueError("No matching contracts; checkpoint was not advanced")
        return checkpoint, results

    def _namespace(self, event: DataEvent, contract: Contract) -> int:
        configuration = json.dumps(
            {
                "key": contract.key,
                **(
                    {"partition_by": contract.partition_by, "delivery": asdict(contract.delivery)}
                    if contract.partition_by is not None
                    else {}
                ),
                "rules": sorted(
                    [
                        {
                            "id": r.rule_id,
                            "severity": r.severity,
                            **(
                                {"unique": r.fields, "ignore_nulls": r.ignore_nulls}
                                if isinstance(r, Unique)
                                else {}
                            ),
                        }
                        for r in contract.rules
                    ],
                    key=lambda r: r["id"],
                ),
            },
            sort_keys=True,
        )
        scope = (event.source, event.dataset, contract.name, contract.version)
        known = self._db.execute(
            """SELECT id FROM state_namespaces
            WHERE source=? AND dataset=? AND contract=? AND version=?""",
            scope,
        ).fetchone()
        if (
            known is None
            and self._db.execute(
                """SELECT 1 FROM results WHERE source=? AND dataset=?
            AND contract=? AND contract_version=? LIMIT 1""",
                scope,
            ).fetchone()
            is not None
        ):
            raise StreamConfigurationError(
                "This contract version has stateless history; use a new version for stateful replay"
            )
        self._db.execute(
            """INSERT OR IGNORE INTO state_namespaces
            (source, dataset, contract, version, configuration) VALUES (?, ?, ?, ?, ?)""",
            (*scope, configuration),
        )
        row = self._db.execute(
            """SELECT id, configuration FROM state_namespaces
            WHERE source=? AND dataset=? AND contract=? AND version=?""",
            scope,
        ).fetchone()
        if row["configuration"] != configuration:
            raise StreamConfigurationError("Stateful contract changed; increment its version")
        return row["id"]

    def _apply(self, event: DataEvent) -> tuple[ValidationResult, ...]:
        contracts = self.matching_contracts(event.source, event.dataset)
        if not contracts:
            return ()
        if event.sequence is None:
            raise ValueError("Stateful events require an explicit per-record sequence")
        digest = fingerprint([event.operation, event.sequence, event.before, event.after])
        return tuple(self._apply_contract(event, contract, digest) for contract in contracts)

    def _apply_contract(self, event, contract, digest):
        namespace = self._namespace(event, contract)
        replay = self._db.execute(
            "SELECT * FROM state_events WHERE namespace=? AND event_id=?",
            (namespace, event.event_id),
        ).fetchone()
        if replay is not None:
            if replay["fingerprint"] != digest:
                raise EventConflictError("Event ID was reused with different payload or sequence")
            saved = json.loads(replay["result_json"])
            saved["violations"] = tuple(Violation(**v) for v in saved["violations"])
            saved["evaluated_at"] = datetime.fromisoformat(saved["evaluated_at"])
            return replace(ValidationResult(**saved), disposition="replayed")

        deleted = event.operation == "delete"
        record = event.before if deleted else event.after
        key = record_key(record, contract.key)
        if event.operation == "update" and event.before is not None:
            if record_key(event.before, contract.key) != key:
                raise ValueError("Key-changing updates require a delete followed by an insert")
        prior = self._db.execute(
            "SELECT * FROM state_records WHERE namespace=? AND key_hash=?",
            (namespace, key),
        ).fetchone()
        if prior is not None and event.sequence == prior["sequence"]:
            raise SequenceConflictError("Different events have the same per-record sequence")
        stale = prior is not None and event.sequence < prior["sequence"]
        now = datetime.now(UTC)
        violations = ()
        if not stale:
            unique_rules = {r.rule_id: r for r in contract.rules if isinstance(r, Unique)}
            affected = {key} | self._neighbors(namespace, key)
            self._db.execute(
                "DELETE FROM state_unique_values WHERE namespace=? AND key_hash=?",
                (namespace, key),
            )
            baseline = []
            if not deleted:
                baseline.extend(
                    evaluate_rules(record, (r for r in contract.rules if not isinstance(r, Unique)))
                )
                for rule in unique_rules.values():
                    token, violation = rule.inspect(record)
                    if violation is not None:
                        baseline.append(violation)
                    if token is not None:
                        self._db.execute(
                            "INSERT INTO state_unique_values VALUES (?, ?, ?, ?)",
                            (namespace, key, rule.rule_id, token),
                        )
            self._db.execute(
                """INSERT INTO state_records VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(namespace, key_hash) DO UPDATE SET
                sequence=excluded.sequence, deleted=excluded.deleted,
                violations=excluded.violations""",
                (
                    namespace,
                    key,
                    event.sequence,
                    int(deleted),
                    json.dumps([asdict(v) for v in baseline]),
                ),
            )
            delta = int(not deleted) - int(prior is not None and not prior["deleted"])
            self._db.execute(
                "UPDATE state_namespaces SET record_count=record_count+? WHERE id=?",
                (delta, namespace),
            )
            affected |= self._neighbors(namespace, key)
            duplicate_counts = {}
            for affected_key in sorted(affected):
                current = self._current_violations(
                    namespace, affected_key, unique_rules, duplicate_counts
                )
                self._sync_incidents(
                    namespace, affected_key, current, event.event_id, now.isoformat()
                )
                if affected_key == key:
                    violations = current
        result = ValidationResult(
            event.event_id,
            event.source,
            event.dataset,
            contract.name,
            contract.version,
            tuple(violations),
            "skipped"
            if stale or deleted
            else ("failed" if any(v.severity == "error" for v in violations) else "passed"),
            now,
            key,
            "stale" if stale else "applied",
        )
        self.store._save(result)
        self._db.execute(
            "INSERT INTO state_events VALUES (?, ?, ?, ?)",
            (namespace, event.event_id, digest, json.dumps(result.to_dict())),
        )
        return result

    def _neighbors(self, namespace, key) -> set[str]:
        return {
            row[0]
            for row in self._db.execute(
                """SELECT other.key_hash FROM state_unique_values mine
            JOIN state_unique_values other ON mine.namespace=other.namespace
            AND mine.rule_id=other.rule_id AND mine.value_hash=other.value_hash
            WHERE mine.namespace=? AND mine.key_hash=?""",
                (namespace, key),
            )
        }

    def _current_violations(self, namespace, key, rules, counts) -> tuple[Violation, ...]:
        row = self._db.execute(
            "SELECT deleted, violations FROM state_records WHERE namespace=? AND key_hash=?",
            (namespace, key),
        ).fetchone()
        if row is None or row["deleted"]:
            return ()
        violations = [Violation(**v) for v in json.loads(row["violations"])]
        for member in self._db.execute(
            "SELECT rule_id, value_hash FROM state_unique_values WHERE namespace=? AND key_hash=?",
            (namespace, key),
        ):
            group = (member["rule_id"], member["value_hash"])
            if group not in counts:
                counts[group] = self._db.execute(
                    """SELECT count(*) FROM state_unique_values
                    WHERE namespace=? AND rule_id=? AND value_hash=?""",
                    (namespace, *group),
                ).fetchone()[0]
            count = counts[group]
            if count > 1:
                violations.append(rules[member["rule_id"]].duplicate())
        return tuple(violations)

    def _sync_incidents(self, namespace, key, violations, event_id, now):
        existing = {
            row["rule_id"]: row
            for row in self._db.execute(
                """SELECT * FROM state_incidents
                WHERE namespace=? AND key_hash=? AND resolved_at IS NULL""",
                (namespace, key),
            )
        }
        desired = {v.rule_id: v for v in violations}
        same = set()
        for rule_id, issue in existing.items():
            violation = desired.get(rule_id)
            if violation is not None and all(
                issue[field] == getattr(violation, field)
                for field in ("code", "message", "field", "severity")
            ):
                same.add(rule_id)
                self._db.execute(
                    "UPDATE state_incidents SET last_event_id=?, last_seen=? WHERE id=?",
                    (event_id, now, issue["id"]),
                )
            else:
                self._db.execute(
                    "UPDATE state_incidents SET resolved_event_id=?, resolved_at=? WHERE id=?",
                    (event_id, now, issue["id"]),
                )
        for rule_id, violation in desired.items():
            if rule_id not in same:
                self._db.execute(
                    """INSERT INTO state_incidents
                    (namespace,key_hash,rule_id,code,message,field,severity,
                     opened_event_id,opened_at,last_event_id,last_seen)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        namespace,
                        key,
                        rule_id,
                        violation.code,
                        violation.message,
                        violation.field,
                        violation.severity,
                        event_id,
                        now,
                        event_id,
                        now,
                    ),
                )

    def incidents(
        self,
        *,
        status: str = "open",
        contract: str | None = None,
        source: str | None = None,
        version: str | None = None,
        limit: int = 100,
    ) -> list[dict]:
        """Current open incidents by default; status='all' includes resolved history."""
        if status not in {"open", "resolved", "all"}:
            raise ValueError("status must be open, resolved or all")
        if type(limit) is not int or limit <= 0:
            raise ValueError("limit must be positive")
        clauses, params = [], []
        if status != "all":
            clauses.append("i.resolved_at IS " + ("NULL" if status == "open" else "NOT NULL"))
        for field, value in (("contract", contract), ("source", source), ("version", version)):
            if value is not None:
                clauses.append(f"n.{field}=?")
                params.append(value)
        query = """SELECT i.*, n.source, n.dataset, n.contract, n.version
                   FROM state_incidents i JOIN state_namespaces n ON i.namespace=n.id"""
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY i.id DESC LIMIT ?"
        return [dict(row) for row in self._db.execute(query, (*params, limit))]

    def stats(self, *, contract: str, source: str) -> dict[str, int]:
        """Counts for this registered contract/version, never a readiness verdict."""
        registered = self._contracts[contract]
        row = self._db.execute(
            """SELECT id, record_count FROM state_namespaces
            WHERE source=? AND dataset=? AND contract=? AND version=?""",
            (source, registered.dataset, contract, registered.version),
        ).fetchone()
        if row is None:
            return {"records": 0, "open_incidents": 0, "failed_records": 0}
        counts = self._db.execute(
            """SELECT count(*), count(DISTINCT CASE WHEN severity='error' THEN key_hash END)
            FROM state_incidents WHERE namespace=? AND resolved_at IS NULL""",
            (row["id"],),
        ).fetchone()
        return {
            "records": row["record_count"],
            "open_incidents": counts[0],
            "failed_records": counts[1],
        }
