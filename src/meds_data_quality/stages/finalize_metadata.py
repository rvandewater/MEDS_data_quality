"""The `dq_finalize_metadata` stage: the input's metadata, carried over, with the data quality record.

MEDS-Transforms passes only `codes.parquet` from one metadata stage to the next, so a pipeline of data stages ends
without the rest of `metadata/`. This stage copies every file of its input metadata (`codes.parquet`,
`subject_splits.parquet`, `dataset.json`, ...) to its `reducer_output_dir`, and appends a record per data quality
stage that ran before it to `dataset.json` (`meds_data_quality.record`).

When other metadata stages follow (such as suMEDS's `sumeds_normalize_units` and `sumeds_enrich`), it also writes
everything but `codes.parquet` to the pipeline's `metadata/` at once: the last metadata stage then writes its
`codes.parquet` beside them, and `sumeds_enrich` finds the `dataset.json` to record its enrichment in. Subjects are
never dropped, so the splits stay valid; `codes.parquet` is copied unchanged.
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path
from typing import Any

import meds
from MEDS_transforms.configs.stage import StageConfig
from MEDS_transforms.stages import Stage

from ..record import RECORD_KEY, append_records, counts_dir, merge_stage_counts
from . import check_new_output

logger = logging.getLogger(__name__)

STAGE_NAME = "dq_finalize_metadata"
DATASET_JSON = Path(meds.dataset_metadata_filepath).name
CODES = Path(meds.code_metadata_filepath).name


def stages_before(cfg: Any) -> list[str]:
    """The names of the pipeline's stages that run before this one."""
    names = []
    for stage in cfg.get("stages") or []:
        name = StageConfig.from_arg(stage).name
        if name == cfg.stage:
            break
        names.append(name)
    return names


def write_metadata(
    source: Path, destination: Path, records: list[dict[str, Any]], codes: bool = True
) -> None:
    """Copy the metadata in `source` (with `codes.parquet` only if `codes`) to `destination`, and its
    `dataset.json` with `records` appended."""
    if source.resolve() != destination.resolve():
        skip = [DATASET_JSON] if codes else [DATASET_JSON, CODES]
        shutil.copytree(
            source,
            destination,
            dirs_exist_ok=True,
            ignore=lambda folder, names: skip if Path(folder) == source else [],
        )
    append_records(source / DATASET_JSON, destination / DATASET_JSON, records)


def _main(cfg: Any) -> None:
    """Carry the input's metadata over to the output, and record the data quality stages that ran before.

    Every file of `metadata_input_dir` is copied to `reducer_output_dir`, and when that is not the pipeline's
    `metadata/` (other metadata stages follow), every file but `codes.parquet` to `metadata/` as well. The
    per-shard counts of each earlier stage of the pipeline are merged and appended to the `meds_data_quality`
    list of `dataset.json`, which keeps every other key. No options.
    """
    if cfg.get("worker", 0) != 0:
        return
    stage_cfg = cfg.stage_cfg
    check_new_output(cfg, STAGE_NAME)
    source = Path(stage_cfg.metadata_input_dir)
    records = []
    for name in stages_before(cfg):
        if (record := merge_stage_counts(counts_dir(cfg.output_dir, name))) is not None:
            records.append(record)
            counts = record["counts"]
            logger.info(
                f"{name}: {record['check']} ({record['action']}) over {record['shards']} shards: "
                f"{counts.get('events_flagged', 0):,} events flagged, {counts.get('events_dropped', 0):,} dropped."
            )
    if not records:
        logger.warning(
            f"{STAGE_NAME}: no data quality counts from the stages before it; none recorded."
        )
    destination = Path(stage_cfg.reducer_output_dir)
    write_metadata(source, destination, records)
    final = Path(cfg.output_dir) / Path(meds.code_metadata_filepath).parent
    if destination.resolve() != final.resolve():
        write_metadata(source, final, records, codes=False)
    logger.info(
        f"Recorded {len(records)} data quality record(s) under {RECORD_KEY} in {final / DATASET_JSON}."
    )


main = Stage.register(main_fn=_main, stage_name=STAGE_NAME, is_metadata=True)
