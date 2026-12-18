"""Implausible event times: placeholder dates, events after the end of the data, and events before birth.

Real datasets carry times no prediction should see: placeholders far in the past (an observation in 1800, a birth
year of 1900) or the future (a visit in 2122), scheduled appointments and planned ends after the export date, and
events before the subject's birth. These rules flag them; each is off unless set:

- `event_time_min`: timed events before this date or time (`before_min`);
- `event_time_max`: timed events after this time; a date means the end of that day, and `dataset_version` takes
  the dataset's `dataset_version` from `metadata/dataset.json` (`after_max`);
- `drop_events_before_birth` with `birth_margin_days`: timed events earlier than the subject's `MEDS_BIRTH` time
  minus the margin (`before_birth`).

`report_placeholder_birth_years` flags nothing: it counts the subjects born in these years, or before
`event_time_min`'s year. Untimed (static) events and the `MEDS_BIRTH` and `MEDS_DEATH` events are never flagged,
and no subject is dropped. An event that breaks several rules is counted once, under the first of `REASONS`.

`filter_event_times` applies the rules to one frame of events, such as a MEDS data shard; the
`dq_filter_event_times` stage applies them to every shard of a dataset. An ETL that rewrites its shards anyway can
call it per shard itself, and record the counts as the stage does (`counts_header`, `MEDS_data_quality.record`).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time
from typing import Any

import meds
import polars as pl

#: The name of the check in its record (`counts_header`).
CHECK = "event_times"
#: Why an event is flagged, in the order the rules are checked.
REASONS = ("before_min", "after_max", "before_birth")
#: The codes that are never flagged: the subject's anchors.
PROTECTED_CODES = (meds.birth_code, meds.death_code)
#: What happens to flagged events: dropped, or only counted.
ACTIONS = ("drop", "report")
#: The `event_time_max` value that takes the dataset's `dataset_version`.
DATASET_VERSION = "dataset_version"
#: The group of an event whose `group_by` value is null.
NO_GROUP = "<none>"
#: The columns `flag_event_times` adds.
REASON_COLUMN = "_dq_reason"
GROUP_COLUMN = "_dq_group"


def _parse_time(value: Any, end_of_day: bool, option: str) -> datetime:
    """A naive datetime from an ISO date or datetime (a `date` or `datetime` too); a date is the start of its day,
    or with `end_of_day` its last microsecond.

    Examples:
        >>> _parse_time("1900-01-01", False, "event_time_min")
        datetime.datetime(1900, 1, 1, 0, 0)
        >>> _parse_time("2026-12-11", True, "event_time_max")
        datetime.datetime(2026, 12, 11, 23, 59, 59, 999999)
        >>> _parse_time("2026-12-11T08:30", True, "event_time_max")
        datetime.datetime(2026, 12, 11, 8, 30)
        >>> _parse_time("1900-13-01", False, "event_time_min")
        Traceback (most recent call last):
            ...
        ValueError: event_time_min: '1900-13-01' is not an ISO date (YYYY-MM-DD) or datetime (YYYY-MM-DDTHH:MM:SS).
        >>> _parse_time("2026-12-11T00:00+01:00", True, "event_time_max")
        Traceback (most recent call last):
            ...
        ValueError: event_time_max: '2026-12-11T00:00+01:00' has a time zone; MEDS times have none, give a local time.
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime.combine(value, time.max if end_of_day else time.min)
    else:
        text = str(value).strip()
        try:
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
                parsed = datetime.combine(
                    date.fromisoformat(text), time.max if end_of_day else time.min
                )
            else:
                parsed = datetime.fromisoformat(text)
        except ValueError:
            raise ValueError(
                f"{option}: {value!r} is not an ISO date (YYYY-MM-DD) or datetime (YYYY-MM-DDTHH:MM:SS)."
            ) from None
    if parsed.tzinfo is not None:
        raise ValueError(
            f"{option}: {value!r} has a time zone; MEDS times have none, give a local time."
        )
    return parsed


@dataclass(frozen=True)
class TimeWindow:
    """The resolved rules: `time_min` and `time_max` (None: no bound), `drop_before_birth` with
    `birth_margin_days`, `placeholder_birth_years`, and `time_max_from` (`dataset_version` when `time_max` came
    from it). `to_dict` gives the settings as they are recorded."""

    time_min: datetime | None = None
    time_max: datetime | None = None
    drop_before_birth: bool = False
    birth_margin_days: int = 0
    placeholder_birth_years: tuple[int, ...] = field(default=(1900,))
    time_max_from: str | None = None

    @property
    def active(self) -> bool:
        """Whether any rule flags events: a bound is set, or events before birth are flagged."""
        return (
            self.time_min is not None
            or self.time_max is not None
            or self.drop_before_birth
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_time_min": self.time_min.isoformat() if self.time_min else None,
            "event_time_max": self.time_max.isoformat() if self.time_max else None,
            "event_time_max_from": self.time_max_from,
            "drop_events_before_birth": self.drop_before_birth,
            "birth_margin_days": self.birth_margin_days,
            "report_placeholder_birth_years": list(self.placeholder_birth_years),
        }


def resolve_window(
    options: Mapping[str, Any], dataset: Mapping[str, Any] | None = None
) -> TimeWindow:
    """The rules of the stage options `options` (`event_time_min`, `event_time_max`, `drop_events_before_birth`,
    `birth_margin_days`, `report_placeholder_birth_years`; missing ones are off). `event_time_max: dataset_version`
    takes `dataset`'s (`metadata/dataset.json`) `dataset_version`, which must then be an ISO date or datetime.

    Examples:
        >>> w = resolve_window({"event_time_min": "1900-01-01", "event_time_max": "dataset_version"},
        ...                    {"dataset_version": "2026-12-11"})
        >>> w.time_min, w.time_max, w.time_max_from, w.active
        (datetime.datetime(1900, 1, 1, 0, 0), datetime.datetime(2026, 12, 11, 23, 59, 59, 999999), 'dataset_version', True)
        >>> resolve_window({}).active
        False
        >>> resolve_window({"report_placeholder_birth_years": 1901}).placeholder_birth_years
        (1901,)
        >>> resolve_window({"event_time_max": "dataset_version"}, {"dataset_version": "unknown:0.8.0"})
        Traceback (most recent call last):
            ...
        ValueError: event_time_max: dataset_version needs the dataset's dataset_version (metadata/dataset.json) to be a date (YYYY-MM-DD) or datetime, such as the export date; it is 'unknown:0.8.0'. Or give the date itself.
        >>> resolve_window({"birth_margin_days": -1})
        Traceback (most recent call last):
            ...
        ValueError: birth_margin_days: -1 is negative.
    """
    raw_max = options.get("event_time_max")
    time_max_from = None
    if raw_max is not None and str(raw_max).strip() == DATASET_VERSION:
        version = (dataset or {}).get(DATASET_VERSION)
        try:
            if version is None:
                raise ValueError
            raw_max = _parse_time(version, True, "event_time_max")
        except ValueError:
            raise ValueError(
                "event_time_max: dataset_version needs the dataset's dataset_version (metadata/dataset.json) to "
                "be a date (YYYY-MM-DD) or datetime, such as the export date; it is "
                f"{version!r}. Or give the date itself."
            ) from None
        time_max_from = DATASET_VERSION
    years = options.get("report_placeholder_birth_years")
    if years is None:
        years = ()
    elif isinstance(years, int | str):
        years = (years,)
    margin = int(options.get("birth_margin_days") or 0)
    if margin < 0:
        raise ValueError(f"birth_margin_days: {margin} is negative.")
    return TimeWindow(
        time_min=_parse_time(options["event_time_min"], False, "event_time_min")
        if options.get("event_time_min") is not None
        else None,
        time_max=_parse_time(raw_max, True, "event_time_max")
        if raw_max is not None
        else None,
        drop_before_birth=bool(options.get("drop_events_before_birth", False)),
        birth_margin_days=margin,
        placeholder_birth_years=tuple(int(y) for y in years),
        time_max_from=time_max_from,
    )


def counts_header(
    window: TimeWindow,
    stage: str,
    *,
    action: str = "drop",
    group_by: str | None = "source_block",
) -> dict[str, Any]:
    """The header of the counts of `window` applied by the stage `stage` (`MEDS_data_quality.record.HEADER_KEYS`):
    the `check`, the `stage`, the `action` and the resolved `settings`, with `group_by`. Each shard's counts of a run
    carry it (`MEDS_data_quality.record.write_shard_counts`), and `MEDS_data_quality.record.merge_stage_counts`
    merges them into the run's record.

    Examples:
        >>> header = counts_header(TimeWindow(drop_before_birth=True), "omop_codes_metadata")
        >>> header["check"], header["stage"], header["action"]
        ('event_times', 'omop_codes_metadata', 'drop')
        >>> header["settings"]["drop_events_before_birth"], header["settings"]["group_by"]
        (True, 'source_block')
    """
    if action not in ACTIONS:
        raise ValueError(f"action must be one of {ACTIONS}, got {action!r}.")
    return {
        "check": CHECK,
        "stage": stage,
        "action": action,
        "settings": {**window.to_dict(), "group_by": group_by},
    }


def flag_event_times(
    df: pl.DataFrame | pl.LazyFrame, window: TimeWindow, group_by: str | None = None
) -> pl.LazyFrame:
    """`df` (MEDS events: `subject_id`, `time`, `code`) with two columns added, lazily and in order:
    `REASON_COLUMN`, the first of `REASONS` the event breaks (null if none), and `GROUP_COLUMN`, the value of the
    column `group_by` up to its first `/` (the table of a `source_block`, the prefix of a `code`; `NO_GROUP` when
    null), or null when `group_by` is None or not a column of `df`.

    A subject's birth is its earliest `MEDS_BIRTH` time in `df`, so a subject's events must all be in `df`, as in
    a MEDS data shard; a subject without one has no event before birth.
    """
    lf = df.lazy()
    t = pl.col("time")
    reason = pl.when(t.is_null() | pl.col("code").is_in(PROTECTED_CODES)).then(
        pl.lit(None, pl.String)
    )
    if window.time_min is not None:
        reason = reason.when(t < window.time_min).then(pl.lit("before_min"))
    if window.time_max is not None:
        reason = reason.when(t > window.time_max).then(pl.lit("after_max"))
    if window.drop_before_birth:
        birth = t.filter(pl.col("code") == meds.birth_code).min().over("subject_id")
        reason = reason.when(
            t < birth - pl.duration(days=window.birth_margin_days)
        ).then(pl.lit("before_birth"))
    reason = reason.otherwise(pl.lit(None, pl.String))
    if group_by is not None and group_by in lf.collect_schema():
        group = (
            pl.col(group_by)
            .cast(pl.String)
            .str.extract(r"^([^/]*)", 1)
            .fill_null(NO_GROUP)
        )
    else:
        group = pl.lit(None, pl.String)
    return lf.with_columns(reason.alias(REASON_COLUMN), group.alias(GROUP_COLUMN))


def count_flags(
    flagged: pl.DataFrame, window: TimeWindow, grouped: bool
) -> dict[str, Any]:
    """The counts of a `flag_event_times` frame: `events`, `events_flagged`, flagged events `by_reason` and, if
    `grouped`, `by_group` (group, then reason), `placeholder_birth_year_subjects` (born in a
    `placeholder_birth_years` year or before `time_min`'s year) and `subjects_all_events_flagged`."""
    flags = flagged.filter(pl.col(REASON_COLUMN).is_not_null())
    by_reason = flags.group_by(REASON_COLUMN).len()
    by_reason = dict(by_reason.iter_rows())
    counts: dict[str, Any] = {
        "events": flagged.height,
        "events_flagged": flags.height,
        "by_reason": {r: int(by_reason[r]) for r in REASONS if r in by_reason},
    }
    if grouped:
        by_group: dict[str, dict[str, int]] = {}
        for group, why, n in (
            flags.group_by(GROUP_COLUMN, REASON_COLUMN)
            .len()
            .sort(GROUP_COLUMN)
            .iter_rows()
        ):
            by_group.setdefault(group, {})[why] = int(n)
        counts["by_group"] = {
            g: {r: rs[r] for r in REASONS if r in rs} for g, rs in by_group.items()
        }
    births = (
        flagged.filter(
            (pl.col("code") == meds.birth_code) & pl.col("time").is_not_null()
        )
        .group_by("subject_id")
        .agg(year=pl.col("time").min().dt.year())
    )
    placeholder = (
        pl.col("year").is_in(list(window.placeholder_birth_years))
        if window.placeholder_birth_years
        else pl.lit(False)
    )
    if window.time_min is not None:
        placeholder = placeholder | (pl.col("year") < window.time_min.year)
    counts["placeholder_birth_year_subjects"] = int(births.filter(placeholder).height)
    emptied = (
        flagged.group_by("subject_id")
        .agg(pl.col(REASON_COLUMN).is_not_null().all())
        .filter(pl.col(REASON_COLUMN))
    )
    counts["subjects_all_events_flagged"] = int(emptied.height)
    return counts


def filter_event_times(
    df: pl.DataFrame | pl.LazyFrame,
    window: TimeWindow,
    *,
    group_by: str | None = "source_block",
    action: str = "drop",
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Apply `window` to the MEDS events `df`: with `action` `drop` the events it flags are dropped, with `report`
    they are only counted. Returns the events kept, in their order and with their columns, and the counts
    (`count_flags`, plus `events_dropped`). `df` is collected once.

    Examples:
        >>> from datetime import datetime as dt
        >>> df = pl.DataFrame({
        ...     "subject_id": [1, 1, 1, 1, 1, 1, 2],
        ...     "time": [None, dt(1990, 1, 1), dt(1800, 1, 1), dt(1989, 6, 1), dt(2030, 1, 1), dt(2020, 1, 1),
        ...              dt(1900, 1, 1)],
        ...     "code": ["GENDER//F", "MEDS_BIRTH", "LOINC//1", "LOINC//2", "Visit//OP", "LOINC//3", "MEDS_BIRTH"],
        ...     "source_block": ["person/gender", "person/birth", "observation/observation",
        ...                      "measurement/measurement", "visit_occurrence/visit", "measurement/measurement",
        ...                      "person/birth"],
        ... })
        >>> window = TimeWindow(dt(1900, 1, 1), dt(2026, 12, 11, 23, 59, 59), True, 0)
        >>> kept, counts = filter_event_times(df, window)
        >>> kept["code"].to_list()
        ['GENDER//F', 'MEDS_BIRTH', 'LOINC//3', 'MEDS_BIRTH']
        >>> counts["by_group"]
        {'measurement': {'before_birth': 1}, 'observation': {'before_min': 1}, 'visit_occurrence': {'after_max': 1}}
        >>> counts["events_dropped"], counts["placeholder_birth_year_subjects"]
        (3, 1)
        >>> kept, counts = filter_event_times(df, window, group_by=None, action="report")
        >>> kept.equals(df), counts["events_flagged"], counts["events_dropped"], "by_group" in counts
        (True, 3, 0, False)
    """
    if action not in ACTIONS:
        raise ValueError(f"action must be one of {ACTIONS}, got {action!r}.")
    lf = df.lazy()
    grouped = group_by is not None and group_by in lf.collect_schema()
    flagged = flag_event_times(lf, window, group_by if grouped else None).collect()
    counts = count_flags(flagged, window, grouped)
    kept = (
        flagged.filter(pl.col(REASON_COLUMN).is_null()) if action == "drop" else flagged
    )
    counts["events_dropped"] = flagged.height - kept.height
    return kept.drop(REASON_COLUMN, GROUP_COLUMN), counts
