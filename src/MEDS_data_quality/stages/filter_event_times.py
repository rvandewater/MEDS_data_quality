"""The `dq_filter_event_times` stage: drop, or only count, events with implausible times in every data shard.

A MEDS-Transforms data stage: it reads each shard of the stage's input (`data_input_dir`) and writes it to the
stage's output, in parallel workers and resumable, through MEDS-Transforms' `map_stage`. The rules are those of
`MEDS_data_quality.event_times`. Each shard's counts go to `<output_dir>/<stage>/dq_counts/` before the shard is
written; `dq_finalize_metadata` merges them into `metadata/dataset.json`. Shards are written in the MEDS data
schema (`meds.DataSchema`), as MEDS-Extract's `finalize_MEDS_data` writes them.
"""

from __future__ import annotations

import logging
import os
from functools import partial
from pathlib import Path
from typing import Any

import meds
import polars as pl
import pyarrow.parquet as pq
from MEDS_transforms.mapreduce import map_stage
from MEDS_transforms.stages import Stage

from ..event_times import ACTIONS, filter_event_times, resolve_window
from ..record import counts_dir, read_dataset_metadata, write_json_atomic
from . import check_new_output, plain

logger = logging.getLogger(__name__)

STAGE_NAME = "dq_filter_event_times"
CHECK = "event_times"
#: The stage's options and defaults: every rule is off.
DEFAULT_CONFIG: dict[str, Any] = {
    "action": "drop",
    "event_time_min": None,
    "event_time_max": None,
    "drop_events_before_birth": False,
    "birth_margin_days": 0,
    "report_placeholder_birth_years": [1900],
    "group_by": "source_block",
}


def write_shard(
    result: tuple[pl.DataFrame, dict[str, Any]],
    out_fp: Path,
    *,
    data_root: Path,
    counts_root: Path,
    header: dict[str, Any],
) -> None:
    """Write a shard's counts, then the shard (MEDS data schema), each through a staged file."""
    kept, counts = result
    shard = out_fp.relative_to(data_root).with_suffix("")
    write_json_atomic(
        counts_root / f"{shard}.json",
        {**header, "shard": shard.as_posix(), "counts": counts},
    )
    table = meds.DataSchema.align(kept.to_arrow())
    out_fp.parent.mkdir(parents=True, exist_ok=True)
    staged = out_fp.with_suffix(f"{out_fp.suffix}.tmp")
    try:
        pq.write_table(table, staged)
        os.replace(staged, out_fp)
    finally:
        staged.unlink(missing_ok=True)
    reasons = ", ".join(f"{r} {n:,}" for r, n in counts["by_reason"].items()) or "none"
    logger.info(
        f"{shard}: {counts['events_flagged']:,} of {counts['events']:,} events flagged ({reasons}), "
        f"{counts['events_dropped']:,} dropped."
    )


def _main(cfg: Any) -> None:
    """Drop, or only count, events with implausible times, in every data shard.

    Options (each rule is off by default; set at least one):

    - `action`: `drop` (default) drops the flagged events; `report` only counts them and leaves the data unchanged.
    - `event_time_min`: flag timed events before this ISO date or datetime (`before_min`).
    - `event_time_max`: flag timed events after this ISO datetime, or after the end of this date;
      `dataset_version` takes the input's `dataset_version` (metadata/dataset.json), which must then be a date
      or datetime (`after_max`).
    - `drop_events_before_birth` and `birth_margin_days` (0): flag timed events earlier than the subject's
      `MEDS_BIRTH` minus the margin, e.g. 270 to keep prenatal records (`before_birth`).
    - `report_placeholder_birth_years` ([1900]): flag nothing; count the subjects born in these years, or before
      `event_time_min`'s year.
    - `group_by` (`source_block`): also count by this column, up to its first `/` (the table of a
      `source_block`); a dataset without it is not grouped; null: no grouping.

    Untimed events and `MEDS_BIRTH` and `MEDS_DEATH` events are never flagged, and no subject is dropped. An event
    that breaks several rules is counted under the first of `before_min`, `after_max`, `before_birth`. The
    counts of each shard go to `<output_dir>/<stage>/dq_counts/`; `dq_finalize_metadata` records them in
    `metadata/dataset.json`.
    """
    stage_cfg = cfg.stage_cfg
    check_new_output(cfg, STAGE_NAME)
    options = {
        name: plain(stage_cfg.get(name, default))
        for name, default in DEFAULT_CONFIG.items()
    }
    action = options["action"]
    if action not in ACTIONS:
        raise ValueError(
            f"{STAGE_NAME}: action must be one of {list(ACTIONS)}, got {action!r}."
        )
    dataset, _, _ = read_dataset_metadata(
        Path(stage_cfg.metadata_input_dir) / Path(meds.dataset_metadata_filepath).name
    )
    window = resolve_window(options, dataset)
    if not window.active:
        raise ValueError(
            f"{STAGE_NAME}: no rule is set. Set event_time_min, event_time_max or drop_events_before_birth."
        )
    group_by = options["group_by"]
    header = {
        "check": CHECK,
        "stage": cfg.stage,
        "action": action,
        "settings": {**window.to_dict(), "group_by": group_by},
    }

    def compute(df):
        return filter_event_times(df, window, group_by=group_by, action=action)

    map_stage(
        cfg,
        compute,
        write_fn=partial(
            write_shard,
            data_root=Path(stage_cfg.output_dir),
            counts_root=counts_dir(cfg.output_dir, cfg.stage),
            header=header,
        ),
    )


main = Stage.register(
    main_fn=_main,
    stage_name=STAGE_NAME,
    is_metadata=False,
    default_config=DEFAULT_CONFIG,
)
