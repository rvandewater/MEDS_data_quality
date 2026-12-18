"""Data quality checks, corrections and assurances for MEDS datasets, as MEDS-Transforms stages."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("MEDS-data-quality")
# Only when run from a checkout that is not installed.
except PackageNotFoundError:  # pragma: no cover
    __version__ = "unknown"
