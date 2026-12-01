"""Reading the incoming CSV."""

import re
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv

from .schema import SOURCE_SCHEMA

_DATE_IN_NAME = re.compile(r"(\d{4}-\d{2}-\d{2})")


def find_csv(input_dir: str) -> Path:
    """SageMaker copies the input object into input_dir; return the single CSV there."""
    files = sorted(p for p in Path(input_dir).rglob("*.csv") if p.is_file())
    if len(files) != 1:
        raise ValueError(f"Expected exactly one CSV in {input_dir}, found {len(files)}: {files}")
    return files[0]


def read_orders(path: Path) -> pa.Table:
    """Read the CSV with the expected column types. Raises if columns are missing or unparseable."""
    header = path.open(encoding="utf-8").readline().strip().split(",")
    missing = [f.name for f in SOURCE_SCHEMA if f.name not in header]
    if missing:
        raise ValueError(f"Missing columns: {missing}")
    table = pacsv.read_csv(
        path,
        convert_options=pacsv.ConvertOptions(
            column_types={f.name: f.type for f in SOURCE_SCHEMA},
            include_columns=[f.name for f in SOURCE_SCHEMA],
            strings_can_be_null=True,
        ),
    )
    return table.select([f.name for f in SOURCE_SCHEMA])


def snapshot_date_from_name(name: str, default: date) -> date:
    """orders_2026-12-01.csv -> 2026-12-01; falls back to `default` when no date is in the name."""
    match = _DATE_IN_NAME.search(name)
    return date.fromisoformat(match.group(1)) if match else default
