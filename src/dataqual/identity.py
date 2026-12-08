"""Typed hashes used for identity, not encryption or anonymization."""

import hashlib
import json
from collections.abc import Mapping


def _typed(value):
    if value is None:
        return ["null"]
    if type(value) is bool:
        return ["bool", value]
    if type(value) is int:
        return ["int", str(value)]
    if type(value) is float:
        return ["float", value.hex() if value else "0x0.0p+0"]
    if type(value) is str:
        return ["str", value]
    if isinstance(value, Mapping):
        if any(not isinstance(k, str) for k in value):
            raise TypeError("Stateful records require string mapping keys")
        return ["object", [[k, _typed(value[k])] for k in sorted(value)]]
    if isinstance(value, (list, tuple)):
        return ["array", [_typed(item) for item in value]]
    raise TypeError("Stateful records require JSON-compatible values; normalize other types first")


def fingerprint(value) -> str:
    encoded = json.dumps(_typed(value), ensure_ascii=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()


def record_key(record: Mapping, fields: tuple[str, ...]) -> str:
    values = []
    for name in fields:
        if name not in record or type(record[name]) not in (str, int):
            raise ValueError("Record key fields must be present string or integer values")
        values.append(record[name])
    return fingerprint(values)
