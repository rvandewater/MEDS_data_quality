# meds_data_quality

Data quality checks, corrections and assurances for any [MEDS](https://github.com/Medical-Event-Data-Standard/meds)
dataset, as [MEDS-Transforms](https://github.com/mmcdermott/MEDS_transforms) stages, with ready-made pipelines that
run over an existing MEDS dataset and write a corrected one, and a record of what was checked in its
`metadata/dataset.json`. It works with [suMEDS](https://github.com/rvandewater/suMEDS): its stages run in the same
pipelines, and both record what they did side by side in `dataset.json`.

The checks read only MEDS columns (`subject_id`, `time`, `code`, ...) and `dataset.json`, so they work for the output
of any ETL. The first check drops events with implausible times.

## Install

```bash
pip install "meds_data_quality @ git+https://github.com/rvandewater/meds_data_quality"
```

It needs Python 3.11 or later and installs MEDS-Transforms 0.7 (the version MEDS-Extract 0.9 uses) and suMEDS 0.6.
The stages are registered in the `MEDS_transforms.stages` entry-point group, so `MEDS_transform-pipeline` and
`MEDS_transform-stage` find them once the package is installed.

## Pipelines

Each pipeline reads the MEDS dataset in `input_dir` and writes a new one to `output_dir`; it never changes the
input. Stage options are given as `++stage_cfg.<option>=<value>` overrides: MEDS-Transforms reads a stage's
settings from the pipeline file itself, and passes these overrides to every stage, which reads only its own options.

**Drop implausible event times** (`event_times.yaml`):

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.event_times.yaml --overrides \
  input_dir=/path/to/MEDS output_dir=/path/to/MEDS_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true
```

**Only count them** (`event_times_report.yaml`, the same options): the output has the same events, and the counts.

**Drop them, then normalise units and enrich the codes with suMEDS** (`event_times_sumeds.yaml`): after the two
stages above, `sumeds_normalize_units` gives each unit of `codes.parquet` one UCUM spelling, and `sumeds_enrich` adds
descriptions and parent codes, with the options of `suMEDS-enrich` (`rules`, `offline`, `packs`, `strict`, ...):

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.event_times_sumeds.yaml --overrides \
  input_dir=/path/to/MEDS output_dir=/path/to/MEDS_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true ++stage_cfg.rules=MIMIC-IV
```

The output is a complete MEDS dataset: `data/` with the same shards, and `metadata/` with the input's
`codes.parquet`, `subject_splits.parquet` and `dataset.json` (plus any other files), the record appended to
`dataset.json`. Every shard is written in the MEDS data schema. As in any MEDS-Transforms pipeline, `output_dir`
also holds `.logs/`, a folder per intermediate stage (the per-shard counts are in
`dq_filter_event_times/dq_counts/`), and the last data stage's Hydra logs in `data/.logs/`; add
`cleanup_intermediates=true` to the overrides to remove the stage folders after a successful run (the counts are
in `dataset.json` by then). For parallel workers, pass MEDS-Transforms a stage runner file,
`--stage_runner_fp runner.yaml`, holding `parallelize: {n_workers: 4, launcher: joblib}` (the launcher needs
`MEDS-transforms[local_parallelism]`). A run started again skips the stages and shards it already finished.
`codes.parquet` is copied unchanged, even for a code that loses all its events.

## Stages

### `dq_filter_event_times` (data stage)

Drops, or only counts, events with implausible times in every data shard. Real datasets carry times no prediction
should see: placeholder dates far in the past (an observation in 1800, a birth year of 1900) or the future (a visit
in 2122), scheduled appointments and planned ends after the export date, and events before birth.

| Option                           | Default        | Flags (reason)                                                                                                                                                             |
| -------------------------------- | -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `action`                         | `drop`         | `drop` drops the flagged events; `report` only counts them and leaves the data unchanged                                                                                  |
| `event_time_min`                 | off            | timed events before this ISO date or datetime (`before_min`)                                                                                                               |
| `event_time_max`                 | off            | timed events after this ISO datetime, or after the end of this date; `dataset_version` takes `dataset.json`'s `dataset_version`, and is an error if that is not a date (`after_max`) |
| `drop_events_before_birth`       | `false`        | timed events earlier than the subject's `MEDS_BIRTH` minus `birth_margin_days` (`before_birth`)                                                                            |
| `birth_margin_days`              | `0`            | how many days before birth are still kept, e.g. `270` for prenatal records                                                                                                 |
| `report_placeholder_birth_years` | `[1900]`       | nothing: counts the subjects born in these years, or before `event_time_min`'s year                                                                                        |
| `group_by`                       | `source_block` | nothing: also counts by this column, up to its first `/` (the table of a MEDS-Extract `source_block`, the prefix of a `code`); a dataset without the column is not grouped; `null`: no grouping |

- Every rule is off by default, and the stage stops with an error when none is set.
- Untimed (static) events and the `MEDS_BIRTH` and `MEDS_DEATH` events are never flagged, and subjects are not
  filtered: the splits stay as they are. A subject without such events could lose all of its events;
  `subjects_all_events_flagged` counts those.
- An event that breaks several rules is counted once, under the first of `before_min`, `after_max`, `before_birth`.
- A subject's birth is its earliest `MEDS_BIRTH` time; a subject without one has no event before birth.

Each shard is read lazily, flagged with Polars expressions, and collected once to be written, as MEDS-Transforms'
own stages do. Its counts are written to `<output_dir>/<stage>/dq_counts/<shard>.json` before the shard, so every
finished shard has its counts.

### `dq_finalize_metadata` (metadata stage)

Copies the input's metadata to the output, merges the per-shard counts of the data quality stages that ran before it
in the pipeline into one record each, and appends those to `dataset.json`. MEDS-Transforms passes only
`codes.parquet` from one metadata stage to the next; when other metadata stages follow (such as suMEDS's), this stage
writes `dataset.json` and the other files to the output's `metadata/` at once, so the last stage's `codes.parquet`
lands beside them and `sumeds_enrich` records its enrichment in the same `dataset.json`. No options.

## The record

`metadata/dataset.json` gets a list under `meds_data_quality`, one record per data quality stage, in the order they
were applied; a dataset checked again (say, reported, then dropped) keeps the earlier records. Every other key is
kept, as suMEDS does for its `sumeds_enrichment` record: the file is validated as MEDS dataset metadata, written
atomically, and keeps its layout. A record holds aggregate counts only: no subject, time or value. They are exact,
since the record lives with the data; apply your small-cell rules before sharing it on its own.

```json
{
  "dataset_name": "...",
  "dataset_version": "2026-12-11",
  "meds_data_quality": [
    {
      "check": "event_times",
      "stage": "dq_filter_event_times",
      "action": "drop",
      "settings": {
        "event_time_min": "1900-01-01T00:00:00",
        "event_time_max": "2026-12-11T23:59:59.999999",
        "event_time_max_from": "dataset_version",
        "drop_events_before_birth": true,
        "birth_margin_days": 0,
        "report_placeholder_birth_years": [1900],
        "group_by": "source_block"
      },
      "counts": {
        "by_group": {
          "measurement": {"before_birth": 4, "before_min": 2},
          "observation": {"before_min": 3},
          "visit_occurrence": {"after_max": 3}
        },
        "by_reason": {"after_max": 3, "before_birth": 4, "before_min": 5},
        "events": 27,
        "events_dropped": 12,
        "events_flagged": 12,
        "placeholder_birth_year_subjects": 1,
        "subjects_all_events_flagged": 0
      },
      "shards": 2,
      "meds_data_quality_version": "0.1.0",
      "recorded_at": "2026-12-18T14:44:05Z"
    }
  ]
}
```

With `action: report`, `events_dropped` is 0 and `events_flagged` says what `drop` would drop.

## In an ETL build

MEDS-Extract 0.9 runs extension stages of a spec's `etl:` block, but only metadata stages after the build:
`etl.post_stages` must be main stages registered with `is_metadata=True`, which edit the finished `metadata/` in
place. `dq_filter_event_times` is a data stage, so `meds-extract-run` rejects it before doing any work:

```text
etl.post_stages stage 'dq_filter_event_times' is a main stage registered with is_metadata=False; post_stages must be
main stages (a function named `main`) registered with is_metadata=True.
```

Run a pipeline on the build's output instead; it writes a corrected copy and leaves the build as it is:

```bash
meds-extract-run spec=OMOP output_dir=/tmp/omop_meds do_download=false input_dir=/path/to/omop_input \
  dataset_version=2026-12-11
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.event_times.yaml --overrides \
  input_dir=/tmp/omop_meds output_dir=/tmp/omop_meds_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true
```

Give the ETL the export date as `dataset_version` to use `event_time_max=dataset_version`.

An ETL that rewrites its data shards anyway can apply a check in that rewrite, at no extra pass, and leave the same
record as the pipeline. Per shard, `event_times.filter_event_times(df, window)` returns the events kept and the
counts, and `record.write_shard_counts` writes the counts with `event_times.counts_header(window, stage)` before the
shard is swapped in. Once every shard is done, `record.merge_stage_counts` merges them into the run's record, and
`record.append_records(fp, fp, [record], replace=True)` adds it to the build's `dataset.json`; `replace` keeps one
record when the stage runs again. [OMOP_MEDS](https://github.com/rvandewater/OMOP_MEDS) does this in its
`omop_codes_metadata` stage, with the options of `dq_filter_event_times` but `action` and `group_by`.

## Adding a check

1. Write the check over one frame of events as Polars expressions in a module of its own, like
   `meds_data_quality/event_times.py` (rules, counts, and a doctest or two).
2. Add a data stage in `meds_data_quality/stages/` that calls MEDS-Transforms' `map_stage` and writes each shard's
   counts to `record.counts_dir(output_dir, stage)` before the shard, with a `check` name, the `action` and the
   resolved `settings` (see `stages/filter_event_times.py`). `dq_finalize_metadata` merges and records any such
   stage that runs before it.
3. Register it in `pyproject.toml` under `[project.entry-points."MEDS_transforms.stages"]`, and add a pipeline in
   `meds_data_quality/pipelines/`, ending with `dq_finalize_metadata`.

## Development

```bash
uv sync
uv run pytest                          # doctests of src/ and the tests, including pipelines run end to end
uv run pre-commit run --all-files
```

### Release

Releases are tag-driven. Pushing a tag `X.Y.Z` runs `.github/workflows/python-build.yaml`: it checks that the tag
equals the `[project] version`, builds the distributions, publishes them to
[PyPI](https://pypi.org/p/meds-data-quality) with trusted publishing, and creates the GitHub release with Sigstore
signatures. Bump and commit the version before tagging:

```bash
uv version --bump patch  # or minor/major
uv run pytest
uv build --clear
git add pyproject.toml uv.lock
git commit -m "Release $(uv version --short)"
VERSION=$(uv version --short)
git tag -a "$VERSION" -m "Release $VERSION"
git push origin main "$VERSION"
```

The first release, 0.1.0, is already the version in `pyproject.toml`: skip the bump and the commit. Before it, add
a pending trusted publisher on PyPI once (Account settings, Publishing, a GitHub publisher): project name
`meds-data-quality`, owner `rvandewater`, repository name `meds_data_quality`, workflow name `python-build.yaml`,
environment name `pypi`.

## Roadmap

Checks and corrections:

- **Events after death**: the other half of OMOP_MEDS's post-check `life`, with a margin for records filed after
  death (autopsy, billing).
- **Duplicate events**: identical `subject_id`, `time`, `code` and values, counted and optionally dropped.
- **Implausible numeric values**: fixed plausible ranges per code (and unit), as opposed to MEDS-Transforms'
  `occlude_outliers`, which occludes values far from a mean fitted on the training split.
- **Placeholder values and dates**: sentinel numbers (`9999`, `-1`), and the share of dates at midnight or on the
  first of a month or year.
- **Visit end before start**: for datasets with visit start and end codes, the codes given as options.
- **Dataset-agnostic checks of OMOP_MEDS's post-check**: shards with the same schema, shards sorted by subject and
  time, no subject in two splits, only static codes untimed, every code in `codes.parquet`. Most are assurances
  (report only) rather than corrections.
- **An in-place variant for ETL builds**: a metadata-registered post-stage that rewrites the finished shards, if
  checks inside `meds-extract-run` turn out to be needed.

suMEDS:

- suMEDS summaries and code catalogs could show the `meds_data_quality` record of the dataset they summarise.
- A plausible-range check could take its ranges from suMEDS code statistics (numeric quantiles per code).
- `codes.parquet` could carry per-code counts of the flagged events, next to suMEDS's code metadata.
