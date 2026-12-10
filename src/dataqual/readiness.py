"""Revision-bound completion and pipeline gates over transactional record state."""

from datetime import UTC, datetime

from dataqual.contracts import Contract
from dataqual.identity import fingerprint, record_key
from dataqual.models import DataEvent
from dataqual.readiness_models import NotReadyError, ReadinessConflictError, ReadinessReport
from dataqual.rules import Unique
from dataqual.stateful import EventConflictError, SequenceConflictError, StatefulDataQual
from dataqual.storage import SQLiteStore


class ReadinessDataQual(StatefulDataQual):
    """Opt-in per-partition readiness for known and announced changes.

    Completion is an adapter/producer assertion that all relevant work has arrived
    and been processed. A gate does not lock or snapshot an external source.
    """

    supports_readiness = True

    def __init__(self, *, store: SQLiteStore):
        super().__init__(store=store)
        self._db.executescript("""
            CREATE TABLE IF NOT EXISTS readiness_partitions (
                namespace INTEGER NOT NULL, partition TEXT NOT NULL,
                revision INTEGER NOT NULL DEFAULT 0,
                completed_revision INTEGER, ever_completed INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(namespace, partition)
            );
            CREATE TABLE IF NOT EXISTS readiness_records (
                namespace INTEGER NOT NULL, key_hash TEXT NOT NULL,
                partition TEXT NOT NULL, active INTEGER NOT NULL,
                PRIMARY KEY(namespace, key_hash)
            );
            CREATE INDEX IF NOT EXISTS readiness_partition_members
                ON readiness_records(namespace, partition, active);
            CREATE TABLE IF NOT EXISTS readiness_pending (
                namespace INTEGER NOT NULL, partition TEXT NOT NULL,
                event_id TEXT NOT NULL, fingerprint TEXT NOT NULL,
                PRIMARY KEY(namespace, partition, event_id)
            );
            CREATE INDEX IF NOT EXISTS readiness_pending_events
                ON readiness_pending(namespace, event_id);
        """)

    def register(self, contract: Contract) -> None:
        if contract.partition_by is None:
            raise ValueError("Readiness contracts require partition_by and delivery")
        super().register(contract)

    @staticmethod
    def _partition(value, contract):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("Partition labels must be nonempty strings")
        contract.delivery.deadline(value)  # Fail closed on invalid dates or DST times.
        return value

    def _resolve(self, contract, source, partition):
        registered = self._contracts[contract]
        if registered.source is not None and registered.source != source:
            raise ValueError("Source does not match this contract")
        self._partition(partition, registered)
        namespace = self._namespace(DataEvent(source, registered.dataset, {}), registered)
        self._ensure_partition(namespace, partition)
        return registered, namespace

    def _ensure_partition(self, namespace, partition):
        self._db.execute(
            "INSERT OR IGNORE INTO readiness_partitions(namespace,partition) VALUES (?,?)",
            (namespace, partition),
        )

    def _touch(self, namespace, partition):
        self._ensure_partition(namespace, partition)
        self._db.execute(
            """UPDATE readiness_partitions SET revision=revision+1, completed_revision=NULL
            WHERE namespace=? AND partition=?""",
            (namespace, partition),
        )

    def _location(self, event, contract, namespace):
        image = event.before if event.operation == "delete" else event.after
        key = record_key(image, contract.key)
        previous = self._db.execute(
            "SELECT partition FROM readiness_records WHERE namespace=? AND key_hash=?",
            (namespace, key),
        ).fetchone()
        old = None if previous is None else previous[0]
        if event.operation == "delete" and contract.partition_by not in image and old is not None:
            target = old
        else:
            target = self._partition(image.get(contract.partition_by), contract)
        if event.operation == "delete" and old is not None and old != target:
            raise ValueError("Delete partition does not match the tracked record")
        if event.operation == "update" and event.before is not None:
            if record_key(event.before, contract.key) != key:
                raise ValueError("Key-changing updates require a delete followed by an insert")
        return key, old, target

    def announce(self, event: DataEvent) -> None:
        """Durably invalidate affected partitions before enqueueing a well-formed change.

        Replay announcements are idempotent. Pending work clears only when that
        exact event is processed. Callers must retry the event after a failure.
        """
        if event.sequence is None:
            raise ValueError("Announcements require per-record sequence numbers")
        digest = fingerprint([event.operation, event.sequence, event.before, event.after])
        self.store._require_idle()
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            contracts = self.matching_contracts(event.source, event.dataset)
            if not contracts:
                raise ValueError("No matching readiness contracts")
            for contract in contracts:
                namespace = self._namespace(event, contract)
                seen = self._db.execute(
                    "SELECT fingerprint FROM state_events WHERE namespace=? AND event_id=?",
                    (namespace, event.event_id),
                ).fetchone()
                if seen is not None:
                    if seen[0] != digest:
                        raise EventConflictError(
                            "Announcement reuses an event ID with different data"
                        )
                    continue
                key, old, target = self._location(event, contract, namespace)
                prior = self._db.execute(
                    "SELECT sequence FROM state_records WHERE namespace=? AND key_hash=?",
                    (namespace, key),
                ).fetchone()
                if prior is not None:
                    if event.sequence == prior[0]:
                        raise SequenceConflictError("Different events have the same sequence")
                    if event.sequence < prior[0]:
                        continue
                pending = self._db.execute(
                    "SELECT fingerprint FROM readiness_pending WHERE namespace=? AND event_id=?",
                    (namespace, event.event_id),
                ).fetchone()
                if pending is not None:
                    if pending[0] != digest:
                        raise EventConflictError("Pending announcement has different data")
                    continue
                partitions = {target, old} - {None}
                if any(isinstance(r, Unique) for r in contract.rules):
                    partitions |= {
                        row[0]
                        for row in self._db.execute(
                            "SELECT partition FROM readiness_partitions WHERE namespace=?",
                            (namespace,),
                        )
                    }
                for partition in partitions:
                    self._touch(namespace, partition)
                    self._db.execute(
                        "INSERT INTO readiness_pending VALUES (?,?,?,?)",
                        (namespace, partition, event.event_id, digest),
                    )

    def _apply_contract(self, event, contract, digest):
        namespace = self._namespace(event, contract)
        pending = self._db.execute(
            "SELECT partition, fingerprint FROM readiness_pending WHERE namespace=? AND event_id=?",
            (namespace, event.event_id),
        ).fetchall()
        if any(row["fingerprint"] != digest for row in pending):
            raise EventConflictError("Processed event differs from its announcement")
        # The parent resolves replay/stale/conflicts before any membership is changed.
        result = super()._apply_contract(event, contract, digest)
        if result.disposition == "applied":
            key, old, target = self._location(event, contract, namespace)
            for partition in {target, old} - {None}:
                self._touch(namespace, partition)
            self._db.execute(
                """INSERT INTO readiness_records VALUES (?,?,?,?)
                ON CONFLICT(namespace,key_hash) DO UPDATE SET
                partition=excluded.partition, active=excluded.active""",
                (namespace, key, target, int(event.operation != "delete")),
            )
        for row in pending:
            self._touch(namespace, row["partition"])
        self._db.execute(
            "DELETE FROM readiness_pending WHERE namespace=? AND event_id=?",
            (namespace, event.event_id),
        )
        return result

    def _sync_incidents(self, namespace, key, violations, event_id, now):
        before = {
            tuple(row)
            for row in self._db.execute(
                """SELECT rule_id,code,message,field,severity FROM state_incidents
            WHERE namespace=? AND key_hash=? AND resolved_at IS NULL""",
                (namespace, key),
            )
        }
        after = {(v.rule_id, v.code, v.message, v.field, v.severity) for v in violations}
        if before != after:
            member = self._db.execute(
                "SELECT partition FROM readiness_records WHERE namespace=? AND key_hash=?",
                (namespace, key),
            ).fetchone()
            if member is not None:
                self._touch(namespace, member[0])
        super()._sync_incidents(namespace, key, violations, event_id, now)

    @staticmethod
    def _now(now):
        now = datetime.now(UTC) if now is None else now
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be a timezone-aware datetime")
        return now.astimezone(UTC)

    def _report(self, contract, source, partition, now):
        registered, namespace = self._resolve(contract, source, partition)
        row = self._db.execute(
            "SELECT * FROM readiness_partitions WHERE namespace=? AND partition=?",
            (namespace, partition),
        ).fetchone()
        records = self._db.execute(
            "SELECT count(*) FROM readiness_records WHERE namespace=? AND partition=? AND active=1",
            (namespace, partition),
        ).fetchone()[0]
        failed = self._db.execute(
            """SELECT count(DISTINCT m.key_hash) FROM readiness_records m
            JOIN state_incidents i ON m.namespace=i.namespace AND m.key_hash=i.key_hash
            WHERE m.namespace=? AND m.partition=? AND m.active=1
            AND i.resolved_at IS NULL AND i.severity='error'""",
            (namespace, partition),
        ).fetchone()[0]
        if any(isinstance(rule, Unique) for rule in registered.rules):
            pending = self._db.execute(
                "SELECT count(DISTINCT event_id) FROM readiness_pending WHERE namespace=?",
                (namespace,),
            ).fetchone()[0]
        else:
            pending = self._db.execute(
                "SELECT count(*) FROM readiness_pending WHERE namespace=? AND partition=?",
                (namespace, partition),
            ).fetchone()[0]
        deadline = registered.delivery.deadline(partition)
        complete = row["completed_revision"] == row["revision"]
        reasons = []
        if failed:
            reasons.append("quality_failures")
        if pending:
            reasons.append("changes_pending")
        if not complete:
            reasons.append("completion_required")
        if records < registered.delivery.min_rows:
            reasons.append("insufficient_rows")
        overdue = deadline is not None and now >= deadline and bool(reasons)
        if overdue:
            reasons.append("deadline_missed")
        if not reasons:
            state = "ready"
        elif failed or overdue or (complete and records < registered.delivery.min_rows):
            state = "blocked"
        elif row["ever_completed"]:
            state = "stale"
        else:
            state = "pending"
        return ReadinessReport(
            contract,
            registered.version,
            source,
            registered.dataset,
            partition,
            state,
            tuple(reasons),
            row["revision"],
            row["completed_revision"],
            records,
            failed,
            pending,
            deadline,
            now,
        )

    def readiness(self, *, contract: str, source: str, partition: str, now=None) -> ReadinessReport:
        now = self._now(now)
        self.store._require_idle()
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            return self._report(contract, source, partition, now)

    def mark_complete(
        self, *, contract: str, source: str, partition: str, expected_revision: int, now=None
    ) -> ReadinessReport:
        """Assert a producer/adapter completion barrier for the observed revision."""
        now = self._now(now)
        if type(expected_revision) is not int or expected_revision < 0:
            raise ValueError("expected_revision must be a nonnegative integer")
        self.store._require_idle()
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            report = self._report(contract, source, partition, now)
            if report.revision != expected_revision:
                raise ReadinessConflictError("Partition changed before completion was recorded")
            if report.pending_events:
                raise NotReadyError(report)
            _, namespace = self._resolve(contract, source, partition)
            self._db.execute(
                """UPDATE readiness_partitions SET completed_revision=revision, ever_completed=1
                WHERE namespace=? AND partition=?""",
                (namespace, partition),
            )
            return self._report(contract, source, partition, now)

    def require_ready(
        self,
        *,
        contract: str,
        source: str,
        partition: str,
        expected_revision: int | None = None,
        now=None,
    ) -> ReadinessReport:
        report = self.readiness(contract=contract, source=source, partition=partition, now=now)
        if expected_revision is not None:
            if type(expected_revision) is not int or expected_revision < 0:
                raise ValueError("expected_revision must be a nonnegative integer")
            if report.revision != expected_revision:
                raise ReadinessConflictError("Partition revision changed since the previous check")
        if not report.ready:
            raise NotReadyError(report)
        return report
