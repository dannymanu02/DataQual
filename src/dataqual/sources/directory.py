"""Discover completed immutable files, with per-record restart positions."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator, Mapping
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from typing import Any

from dataqual.checkpoints import Delivery
from dataqual.sources.files import FileSource
from dataqual.sources.polling import PollingSource


class SourceChangedError(RuntimeError):
    """A producer changed a published file; recovery cannot silently skip/reinterpret it."""


def _digest(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


class DirectorySource(PollingSource):
    """Nonrecursive discovery of supported files accompanied by `<filename>.done`.

    Producers must finish and close a file, then publish its marker. Files and
    names are immutable after publication. Retain incomplete files and markers
    through recovery; completed files may be archived. Hashing costs a full read
    each poll; this connector targets modest directories, not object storage.
    """

    def __init__(
        self,
        directory: str | Path,
        *,
        dataset: str,
        source: str = "files",
        converters: Mapping[str, Callable[[str], Any]] | None = None,
        parser_version: str = "1",
        max_records_per_poll: int = 1000,
    ) -> None:
        if not all(isinstance(x, str) and x.strip() for x in (dataset, source, parser_version)):
            raise ValueError("dataset, source and parser_version must be nonempty")
        if (
            isinstance(max_records_per_poll, bool)
            or not isinstance(max_records_per_poll, int)
            or max_records_per_poll <= 0
        ):
            raise ValueError("max_records_per_poll must be a positive integer")
        self.directory = Path(directory).resolve()
        self.dataset, self.source = dataset, source
        self.converters = dict(converters or {})
        self.parser_version = parser_version
        self.max_records_per_poll = max_records_per_poll

    def configuration(self) -> dict:
        return {
            "kind": "completed-files-v1",
            "directory": str(self.directory),
            "parser_version": self.parser_version,
            "converters": sorted(self.converters),
        }

    def open(self) -> None:
        if not self.directory.is_dir():
            raise FileNotFoundError(f"Directory does not exist: {self.directory}")

    def poll(self, position: dict | None) -> Iterator[Delivery]:
        files = deepcopy(position["files"]) if position is not None else {}
        candidates = sorted(
            path
            for path in self.directory.iterdir()
            if path.suffix.lower() in {".csv", ".json", ".jsonl", ".ndjson"}
            and path.is_file()
            and not path.is_symlink()
            and path.with_name(path.name + ".done").is_file()
        )
        names = {p.name for p in candidates}
        if any(not state["complete"] and name not in names for name, state in files.items()):
            raise SourceChangedError("An unfinished file or its completion marker disappeared")
        count = 0
        for path in candidates:
            digest = _digest(path)
            previous = files.get(path.name)
            if previous is not None and previous["sha256"] != digest:
                raise SourceChangedError(f"Published file changed: {path.name}")
            if previous is not None and previous["complete"]:
                continue
            resume_row = previous["row"] if previous else 0
            records = iter(
                FileSource(
                    path,
                    dataset=self.dataset,
                    source=self.source,
                    converters=self.converters if path.suffix.lower() == ".csv" else None,
                )
            )
            number = 0
            try:
                for number, event in enumerate(records, 1):
                    if number <= resume_row:
                        continue
                    identity = json.dumps(
                        [self.configuration(), path.name, digest, number], sort_keys=True
                    )
                    event = replace(
                        event, event_id="file:" + hashlib.sha256(identity.encode()).hexdigest()
                    )
                    files[path.name] = {"sha256": digest, "row": number, "complete": False}
                    yield Delivery(event, {"files": deepcopy(files)})
                    count += 1
                    if count >= self.max_records_per_poll:
                        return
            finally:
                records.close()
            if number < resume_row or _digest(path) != digest:
                raise SourceChangedError(f"Published file changed during reading: {path.name}")
            files[path.name] = {"sha256": digest, "row": number, "complete": True}
            # Explicit end marker also makes empty files checkpointable.
            yield Delivery(None, {"files": deepcopy(files)})
