from datetime import datetime
from decimal import Decimal

import pytest

from dataqual import Contract, DataEvent, DataQual, SQLiteStore
from dataqual.rules import NotNull, Predicate, Range, Rule


def event(record, **kwargs):
    return DataEvent(source="test", dataset="measurements", after=record, **kwargs)


@pytest.mark.parametrize(
    "record,code",
    [
        ({}, "missing_field"),
        ({"v": None}, "null_value"),
        ({"v": float("nan")}, "null_value"),
        ({"v": Decimal("NaN")}, "null_value"),
        ({"v": Decimal("sNaN")}, "null_value"),
    ],
)
def test_not_null_diagnostics(record, code):
    assert NotNull("v").validate(record).code == code


@pytest.mark.parametrize("value", [0, "", False, "NaN", [], {}])
def test_not_null_preserves_non_null_values(value):
    assert NotNull("v").validate({"v": value}) is None


@pytest.mark.parametrize("value", [0, 1, 0.5, Decimal("0.5")])
def test_range_inclusive(value):
    assert Range("v", minimum=0, maximum=1).validate({"v": value}) is None


@pytest.mark.parametrize(
    "value",
    [True, "0.5", None, float("nan"), float("inf"), Decimal("Infinity"), Decimal("sNaN"), {}],
)
def test_range_invalid_numbers(value):
    assert Range("v", minimum=0).validate({"v": value}).code == "invalid_number"


def test_range_missing_and_outside():
    rule = Range("v", minimum=0, maximum=1)
    assert rule.validate({}).code == "missing_field"
    assert rule.validate({"v": -1}).code == "out_of_range"
    assert rule.validate({"v": 2}).code == "out_of_range"
    assert Range("v", minimum=0).validate({"v": 10**1000}) is None


@pytest.mark.parametrize(
    "bounds", [{}, {"minimum": 2, "maximum": 1}, {"minimum": float("nan")}, {"maximum": True}]
)
def test_range_rejects_bad_configuration(bounds):
    with pytest.raises(ValueError):
        Range("v", **bounds)


def test_consumers_evaluate_same_record_independently():
    quality = DataQual()
    quality.register(Contract("voltage", "measurements", [NotNull("v")]))
    quality.register(Contract("thermal", "measurements", [NotNull("temperature")]))
    voltage, thermal = quality.process(event({"v": 3.7, "temperature": None}))
    assert voltage.passed
    assert not thermal.passed
    assert thermal.violations[0].field == "temperature"


def test_routing_and_unmatched_events():
    quality = DataQual()
    quality.register(Contract("a", "measurements", [NotNull("v")], source="other"))
    quality.register(Contract("b", "orders", [NotNull("v")]))
    assert quality.process(event({})) == ()


def test_custom_rule_errors_fail_closed_and_do_not_stop_other_rules():
    quality = DataQual()
    quality.register(
        Contract(
            "a",
            "measurements",
            [
                Predicate("broken", lambda r: 1 / 0, severity="warning"),
                NotNull("v"),
            ],
        )
    )
    (result,) = quality.process(event({}))
    assert result.status == "failed"
    assert [v.code for v in result.violations] == ["rule_error", "missing_field"]
    assert result.violations[0].severity == "error"


def test_exception_message_does_not_leak_record_data():
    def fail(record):
        raise ValueError(record["secret"])

    quality = DataQual()
    quality.register(Contract("a", "measurements", [Predicate("broken", fail)]))
    (result,) = quality.process(event({"secret": "sensitive-value"}))
    assert "sensitive-value" not in str(result.to_dict())


def test_custom_rule_mutation_is_isolated():
    def mutate(record):
        record["nested"].clear()
        return True

    quality = DataQual()
    quality.register(
        Contract(
            "a",
            "measurements",
            [
                Predicate("mutate", mutate),
                Predicate("check", lambda r: r["nested"] == [1]),
            ],
        )
    )
    record = {"nested": [1]}
    (result,) = quality.process(event(record))
    assert result.passed
    assert record == {"nested": [1]}


def test_warnings_do_not_fail_record():
    quality = DataQual()
    quality.register(Contract("a", "measurements", [NotNull("v", severity="warning")]))
    (result,) = quality.process(event({}))
    assert result.passed and len(result.violations) == 1


def test_delete_is_explicitly_skipped_and_update_checks_after():
    quality = DataQual()
    quality.register(Contract("a", "measurements", [NotNull("v")]))
    (result,) = quality.process(event(None, operation="delete", before={"v": 1}))
    assert result.status == "skipped" and not result.passed
    (result,) = quality.process(event({"v": None}, operation="update", before={"v": 1}))
    assert not result.passed


@pytest.mark.parametrize(
    "kwargs",
    [
        {"operation": "unknown"},
        {"timestamp": datetime(2026, 1, 1)},
        {"event_id": ""},
        {"operation": "delete"},
    ],
)
def test_bad_event_rejected(kwargs):
    with pytest.raises(ValueError):
        event({}, **kwargs)


def test_bad_record_rejected():
    with pytest.raises(TypeError):
        event([1, 2])
    with pytest.raises(TypeError):
        event({1: 2})


def test_contract_validation():
    with pytest.raises(ValueError):
        Contract("a", "b", [])
    with pytest.raises(ValueError):
        Contract("a", "b", [NotNull("v"), NotNull("v")])
    quality = DataQual()
    quality.register(Contract("a", "b", [NotNull("v")]))
    with pytest.raises(ValueError):
        quality.register(Contract("a", "b", [NotNull("v")]))


def test_predicate_cross_column_and_invalid_result():
    quality = DataQual()
    quality.register(
        Contract(
            "a",
            "measurements",
            [
                Predicate("time_order", lambda r: r["end"] > r["start"]),
                Predicate("non_bool", lambda r: "yes"),
            ],
        )
    )
    (result,) = quality.process(event({"start": 2, "end": 1}))
    assert [v.code for v in result.violations] == ["predicate_failed", "rule_error"]


def test_invalid_rule_return_fails_closed():
    class BadRule(Rule):
        def validate(self, record):
            return True

    quality = DataQual()
    quality.register(Contract("a", "measurements", [BadRule("bad")]))
    (result,) = quality.process(event({}))
    assert result.violations[0].code == "rule_error"


def test_durable_incidents_and_idempotent_replay(tmp_path):
    path = tmp_path / "quality.sqlite"
    bad = event({"secret": "do not persist"}, event_id="offset-1")
    with SQLiteStore(path) as store:
        quality = DataQual(store=store)
        quality.register(Contract("a", "measurements", [NotNull("v")]))
        quality.process(bad)
        quality.process(bad)
        assert len(store.incidents()) == len(store.results()) == 1
    with SQLiteStore(path) as store:
        assert len(store.incidents(contract="a")) == 1
        assert store.incidents(contract="other") == []
        assert "do not persist" not in str(store.results())
        quality = DataQual(store=store)
        quality.register(Contract("a", "measurements", [NotNull("v")], version="2"))
        quality.process(bad)
        assert len(store.incidents()) == 2


def test_replay_keys_include_source_and_dataset():
    with SQLiteStore() as store:
        quality = DataQual(store=store)
        quality.register(Contract("a", "measurements", [NotNull("v")]))
        for source in ("one", "two"):
            quality.process(DataEvent(source, "measurements", {}, event_id="same"))
        assert len(store.incidents()) == 2


def test_store_failure_propagates():
    class BrokenStore:
        def save(self, result):
            raise OSError("disk full")

    quality = DataQual(store=BrokenStore())
    quality.register(Contract("a", "measurements", [NotNull("v")]))
    with pytest.raises(OSError, match="disk full"):
        quality.process(event({}))


def test_early_iterator_close_closes_source():
    closed = []

    def source():
        try:
            yield event({})
            yield event({})
        finally:
            closed.append(True)

    quality = DataQual()
    quality.register(Contract("a", "measurements", [NotNull("v")]))
    results = quality.run(source())
    next(results)
    results.close()
    assert closed == [True]


@pytest.mark.parametrize("limit", [0, -1, True, 1.5])
def test_store_limit_validation(limit):
    with SQLiteStore() as store:
        with pytest.raises(ValueError):
            store.incidents(limit=limit)
        with pytest.raises(ValueError):
            store.results(limit=limit)
