"""The data quality record of a MEDS dataset: per-shard counts, merged into `metadata/dataset.json`.

A data stage writes the counts of each shard it checks to `<output_dir>/<stage>/dq_counts/<shard>.json`
(`counts_dir`), before the shard itself, so every finished shard has its counts. The `dq_finalize_metadata` stage
merges them (`merge_stage_counts`) into one record per stage and appends it to the list under `RECORD_KEY` in the
output's `dataset.json`, keeping every other key. A record holds aggregate counts only: no subject, time or value.

The list keeps the records of earlier runs, so a dataset checked twice (say, reported, then dropped) shows both, in
the order they were applied. As suMEDS does for its `sumeds_enrichment` record, the file is validated as MEDS
dataset metadata, written atomically and keeps its layout (compact or indented).
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import meds

from . import __version__

logger = logging.getLogger(__name__)

#: The top-level `metadata/dataset.json` key of the data quality records.
RECORD_KEY = "meds_data_quality"
#: The folder of a stage's per-shard counts, in `<output_dir>/<stage>`.
COUNTS_DIRNAME = "dq_counts"
#: The keys a stage's per-shard counts must agree on to be merged.
HEADER_KEYS = ("check", "stage", "action", "settings")


def counts_dir(output_dir: str | Path, stage: str) -> Path:
    """Where the stage `stage` of a pipeline writing to `output_dir` keeps its per-shard counts."""
    return Path(output_dir) / stage / COUNTS_DIRNAME


def write_json_atomic(
    path: Path, obj: Any, indent: int | None = None, newline: bool = False
) -> None:
    """Write `obj` as JSON to `path` through a staged file, so a reader never sees a partial file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        staged.write_text(
            json.dumps(obj, ensure_ascii=False, indent=indent)
            + ("\n" if newline else ""),
            encoding="utf-8",
        )
        os.replace(staged, path)
    finally:
        staged.unlink(missing_ok=True)


def write_shard_counts(
    directory: str | Path,
    shard: str,
    header: Mapping[str, Any],
    counts: Mapping[str, Any],
) -> Path:
    """Write the `counts` of the shard `shard` (its path under `data/` without `.parquet`, such as `train/0`) with
    `header` (its `HEADER_KEYS`, e.g. `MEDS_data_quality.event_times.counts_header`) to `<directory>/<shard>.json`,
    atomically; returns the file. Written before the shard itself, every shard written has its counts.

    Examples:
        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     header = {"check": "c", "stage": "s", "action": "drop", "settings": {}}
        ...     _ = write_shard_counts(d, "train/0", header, {"events": 3})
        ...     _ = write_shard_counts(d, "held_out/0", header, {"events": 2})
        ...     record = merge_stage_counts(Path(d))
        >>> record["counts"], record["shards"]
        ({'events': 5}, 2)
    """
    fp = Path(directory) / f"{shard}.json"
    write_json_atomic(fp, {**header, "shard": shard, "counts": counts})
    return fp


def sum_counts(total: Mapping[str, Any], counts: Mapping[str, Any]) -> dict[str, Any]:
    """`total` plus `counts`, key by key, at any depth.

    Examples:
        >>> sum_counts({"events": 3, "by_reason": {"after_max": 1}}, {"events": 2, "by_reason": {"before_min": 4}})
        {'events': 5, 'by_reason': {'after_max': 1, 'before_min': 4}}
    """
    out = dict(total)
    for key, value in counts.items():
        if isinstance(value, Mapping):
            out[key] = sum_counts(out.get(key, {}), value)
        else:
            out[key] = out.get(key, 0) + value
    return out


def _sorted(counts: Mapping[str, Any]) -> dict[str, Any]:
    return {
        k: _sorted(v) if isinstance(v, Mapping) else v
        for k, v in sorted(counts.items())
    }


def merge_stage_counts(directory: Path) -> dict[str, Any] | None:
    """One record of the per-shard counts in `directory` (`counts_dir`): their common `HEADER_KEYS`, the summed
    `counts`, the number of `shards`, this package's version and when it was recorded; None without counts."""
    files = sorted(directory.rglob("*.json"))
    if not files:
        return None
    header: dict[str, Any] | None = None
    total: dict[str, Any] = {}
    for fp in files:
        shard = json.loads(fp.read_text(encoding="utf-8"))
        this = {k: shard.get(k) for k in HEADER_KEYS}
        if header is None:
            header = this
        elif this != header:
            raise ValueError(
                f"The shard counts in {directory} were written with different settings ({fp.name}: {this}; "
                f"others: {header}), so they come from different runs. Remove {directory} and the stage's "
                "output, and run the stage again."
            )
        total = sum_counts(total, shard["counts"])
    return {
        **header,
        "counts": _sorted(total),
        "shards": len(files),
        "meds_data_quality_version": __version__,
        "recorded_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def read_dataset_metadata(path: Path) -> tuple[dict[str, Any], int | None, bool]:
    """The MEDS dataset metadata in `path` (validated), its indent (None: compact) and whether it ends in a
    newline; `{}` with a warning when there is no such file."""
    if not path.is_file():
        logger.warning(
            f"No {path}: the data quality record goes to a new dataset.json."
        )
        return {}, None, True
    text = path.read_text(encoding="utf-8")
    metadata = json.loads(text)
    if not isinstance(metadata, dict):
        raise ValueError(
            f"{path} is not a JSON object, so it is not MEDS dataset metadata."
        )
    meds.DatasetMetadataSchema.validate(metadata)
    return metadata, 2 if "\n" in text.strip() else None, text.endswith("\n")


def _header(record: Any) -> dict[str, Any] | None:
    return (
        {k: record.get(k) for k in HEADER_KEYS} if isinstance(record, Mapping) else None
    )


def append_records(
    source: Path,
    destination: Path,
    records: list[dict[str, Any]],
    *,
    replace: bool = False,
) -> dict[str, Any]:
    """Write `source`'s dataset metadata to `destination` (which may be `source`) with `records` appended to the
    list under `RECORD_KEY`, keeping every other key and the file's layout. Returns the metadata written.

    With `replace`, an earlier record with the same `HEADER_KEYS` (check, stage, action and settings) as one of
    `records` is dropped first: a stage that records into the dataset it changes in place (such as an ETL that
    applies a check while it builds) records once, however often it runs. Records of other runs are kept.

    Examples:
        >>> import tempfile
        >>> header = {"check": "event_times", "stage": "s", "action": "drop", "settings": {}}
        >>> with tempfile.TemporaryDirectory() as d:
        ...     fp = Path(d, "dataset.json")
        ...     _ = fp.write_text(json.dumps({"dataset_name": "x"}))
        ...     _ = append_records(fp, fp, [{**header, "counts": {"events": 1}}], replace=True)
        ...     metadata = append_records(fp, fp, [{**header, "counts": {"events": 2}}], replace=True)
        >>> [r["counts"] for r in metadata[RECORD_KEY]]
        [{'events': 2}]
    """
    metadata, indent, newline = read_dataset_metadata(source)
    earlier = metadata.get(RECORD_KEY) or []
    if not isinstance(earlier, list):
        earlier = [earlier]
    if replace:
        headers = [_header(r) for r in records]
        earlier = [r for r in earlier if _header(r) not in headers]
    metadata = {**metadata, RECORD_KEY: [*earlier, *records]}
    meds.DatasetMetadataSchema.validate(metadata)
    write_json_atomic(destination, metadata, indent, newline)
    return metadata
