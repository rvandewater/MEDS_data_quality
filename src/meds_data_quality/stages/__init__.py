"""The MEDS-Transforms stages of meds_data_quality, registered in the `MEDS_transforms.stages` entry-point group.

- `dq_filter_event_times` (data stage): drops, or only counts, events with implausible times in every shard.
- `dq_finalize_metadata` (metadata stage): carries the input's `metadata/` over to the output and records the
  data stages' counts in its `dataset.json`.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any


def check_new_output(cfg: Any, stage: str) -> None:
    """Refuse a run that would write over its input: the stages write a new dataset, never in place."""
    stage_cfg = cfg.stage_cfg
    pairs = [(cfg.get("input_dir"), cfg.get("output_dir"))]
    pairs.append((stage_cfg.get("data_input_dir"), stage_cfg.get("output_dir")))
    for source, target in pairs:
        if source is not None and target is not None:
            if Path(source).resolve() == Path(target).resolve():
                raise ValueError(
                    f"{stage}: the output {target} is the input; give a new output_dir. The stages write a "
                    "corrected copy and never change a dataset in place."
                )


def plain(value: Any) -> Any:
    """`value` from a stage config as a plain Python value (a list for a list)."""
    if isinstance(value, Sequence) and not isinstance(value, str):
        return [plain(v) for v in value]
    return value
