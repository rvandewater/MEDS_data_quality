"""The implausible event times: the per-frame rules, and the `event_times` pipelines over a synthetic MEDS dataset."""

import json
import subprocess
from datetime import datetime as dt
from pathlib import Path

import meds
import polars as pl
import pyarrow.parquet as pq
import pytest

from MEDS_data_quality.event_times import TimeWindow, filter_event_times


def _events(subject: int, birth: dt) -> pl.DataFrame:
    """One subject's MEDS events (synthetic): static, birth, a placeholder date, a prenatal record, an earlier one,
    a normal event, a visit on the export date and a scheduled one after it, and a death after the export date."""
    rows = [
        (None, "GENDER//F", "person/gender"),
        (birth, "MEDS_BIRTH", "person/birth"),
        (dt(1800, 1, 1), "LOINC//placeholder", "observation/observation"),
        (
            birth.replace(year=birth.year - 1, month=6),
            "LOINC//prenatal",
            "measurement/measurement",
        ),
        (birth.replace(year=birth.year - 2), "LOINC//early", "measurement/measurement"),
        (dt(2020, 5, 1, 12), "LOINC//normal", "measurement/measurement"),
        (dt(2026, 12, 11, 23, 0), "Visit//OP", "visit_occurrence/visit"),
        (dt(2027, 1, 3, 9), "Visit//OP", "visit_occurrence/visit"),
        (dt(2027, 2, 1), "MEDS_DEATH", "death/death"),
    ]
    return pl.DataFrame(
        {
            "subject_id": [subject] * len(rows),
            "time": [r[0] for r in rows],
            "code": [r[1] for r in rows],
            "numeric_value": [None] * len(rows),
            "source_block": [r[2] for r in rows],
        },
        schema_overrides={"time": pl.Datetime("us"), "numeric_value": pl.Float32},
    )


COMMON = ["LOINC//normal", "Visit//OP", "MEDS_DEATH"]


@pytest.mark.parametrize(
    "window, kept, by_group",
    [
        # Subject 1's prenatal record is within the margin; subject 2's (1899) is before event_time_min, the first
        # reason that applies.
        (
            TimeWindow(dt(1900, 1, 1), dt(2026, 12, 11, 23, 59, 59, 999999), True, 300),
            [
                ["GENDER//F", "MEDS_BIRTH", "LOINC//prenatal", *COMMON],
                ["GENDER//F", "MEDS_BIRTH", *COMMON],
            ],
            {
                "measurement": {"before_min": 2, "before_birth": 1},
                "observation": {"before_min": 2},
                "visit_occurrence": {"after_max": 2},
            },
        ),
        # Without a margin the prenatal records go too, and so do the placeholder dates, which are before birth.
        (
            TimeWindow(drop_before_birth=True),
            [["GENDER//F", "MEDS_BIRTH", *COMMON[:1], "Visit//OP", *COMMON[1:]]] * 2,
            {"measurement": {"before_birth": 4}, "observation": {"before_birth": 2}},
        ),
        # With nothing set, nothing is flagged.
        (TimeWindow(), None, {}),
    ],
)
def test_filter_event_times_rules_and_counts(window, kept, by_group):
    df = pl.concat([_events(1, dt(1990, 3, 1)), _events(2, dt(1900, 1, 1))])
    out, counts = filter_event_times(df, window)
    # Static, birth and death events stay whatever their time, and the kept events keep their order and columns.
    if kept is None:
        assert out.equals(df)
    else:
        assert out.columns == df.columns
        assert [
            out.filter(pl.col("subject_id") == s)["code"].to_list() for s in (1, 2)
        ] == kept
    assert counts["by_group"] == by_group
    assert (
        counts["events_dropped"] == counts["events_flagged"] == df.height - out.height
    )
    # Subject 2's 1900 birth year is a placeholder; no subject loses every event.
    assert counts["placeholder_birth_year_subjects"] == 1
    assert counts["subjects_all_events_flagged"] == 0


def _write_meds(root: Path, shards: dict[str, pl.DataFrame]) -> None:
    """A synthetic MEDS dataset in `root`, in the MEDS schemas."""
    for name, df in shards.items():
        (root / "data" / name).parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(meds.DataSchema.align(df.to_arrow()), root / "data" / name)
    (root / "metadata").mkdir()
    codes = sorted(set(pl.concat(shards.values())["code"]))
    pq.write_table(
        meds.CodeMetadataSchema.align(
            pl.DataFrame(
                {
                    "code": codes,
                    "description": codes,
                    "parent_codes": [None] * len(codes),
                }
            ).to_arrow()
        ),
        root / meds.code_metadata_filepath,
    )
    splits = [
        (s, name.split("/")[0])
        for name, df in shards.items()
        for s in df["subject_id"].unique()
    ]
    pq.write_table(
        meds.SubjectSplitSchema.align(
            pl.DataFrame(
                splits, schema=["subject_id", "split"], orient="row"
            ).to_arrow()
        ),
        root / meds.subject_splits_filepath,
    )
    (root / meds.dataset_metadata_filepath).write_text(
        json.dumps(
            {
                "dataset_name": "synthetic",
                "dataset_version": "2026-12-11",
                "etl_name": "test",
            }
        )
    )


@pytest.mark.parametrize("action", ["drop", "report"])
def test_event_times_pipeline(tmp_path: Path, action: str):
    """`event_times.yaml` (and its report-only twin) through MEDS-Transforms, into a new, valid MEDS dataset."""
    shards = {
        "train/0.parquet": pl.concat(
            [_events(1, dt(1990, 3, 1)), _events(2, dt(1900, 1, 1))]
        ),
        "held_out/0.parquet": _events(3, dt(1985, 7, 1)),
    }
    source, output = tmp_path / "meds", tmp_path / "checked"
    _write_meds(source, shards)
    pipeline = "event_times.yaml" if action == "drop" else "event_times_report.yaml"
    run = subprocess.run(
        [
            "MEDS_transform-pipeline", f"pkg://MEDS_data_quality.pipelines.{pipeline}", "--overrides",
            f"input_dir={source}", f"output_dir={output}",
            "++stage_cfg.event_time_min=1900-01-01", "++stage_cfg.event_time_max=dataset_version",
            "++stage_cfg.drop_events_before_birth=true",
        ],
        capture_output=True,
        text=True,
    )  # fmt: skip
    log = output / ".logs" / "pipeline.log"
    assert run.returncode == 0, run.stderr + (log.read_text() if log.is_file() else "")

    # A complete, valid MEDS dataset: the same shards, the metadata carried over, every file in its MEDS schema.
    assert sorted(
        p.relative_to(output / "data").as_posix()
        for p in (output / "data").rglob("*.parquet")
    ) == sorted(shards)
    for name in shards:
        meds.DataSchema.validate(pq.read_table(output / "data" / name))
    meds.CodeMetadataSchema.validate(
        pq.read_table(output / meds.code_metadata_filepath)
    )
    assert pq.read_table(output / meds.subject_splits_filepath).equals(
        pq.read_table(source / meds.subject_splits_filepath)
    )
    dataset = json.loads((output / meds.dataset_metadata_filepath).read_text())
    meds.DatasetMetadataSchema.validate(dataset)
    assert {
        k: dataset[k] for k in ("dataset_name", "dataset_version", "etl_name")
    } == json.loads((source / meds.dataset_metadata_filepath).read_text())
    assert "meds_data_quality" not in json.loads(
        (source / meds.dataset_metadata_filepath).read_text()
    )

    after = {name: pl.read_parquet(output / "data" / name) for name in shards}
    if action == "report":
        assert all(after[n].equals(df) for n, df in shards.items())
    else:
        # Without a margin, the prenatal records go too; the visit on the export date stays.
        assert after["held_out/0.parquet"]["code"].to_list() == [
            "GENDER//F",
            "MEDS_BIRTH",
            *COMMON,
        ]
        assert (
            after["train/0.parquet"]["code"].to_list()
            == ["GENDER//F", "MEDS_BIRTH", *COMMON] * 2
        )

    [record] = dataset["meds_data_quality"]
    assert {k: record[k] for k in ("check", "stage", "action", "shards")} == {
        "check": "event_times",
        "stage": "dq_filter_event_times",
        "action": action,
        "shards": 2,
    }
    assert record["settings"]["event_time_max"] == "2026-12-11T23:59:59.999999"
    assert record["settings"]["event_time_max_from"] == "dataset_version"
    counts = record["counts"]
    assert counts["by_reason"] == {"after_max": 3, "before_birth": 4, "before_min": 5}
    assert counts["by_group"] == {
        "measurement": {"before_birth": 4, "before_min": 2},
        "observation": {"before_min": 3},
        "visit_occurrence": {"after_max": 3},
    }
    assert (counts["events"], counts["events_flagged"]) == (27, 12)
    assert counts["events_dropped"] == (12 if action == "drop" else 0)
    assert counts["placeholder_birth_year_subjects"] == 1
