"""Write one file as one Iceberg snapshot.

Each daily file is a full extract of all orders, so each load *overwrites* the table.
Iceberg keeps every previous version as a snapshot, which is what makes
"show me the table as of Tuesday" possible.
"""

from datetime import UTC, date, datetime

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import Table

from .schema import TABLE_SCHEMA


def add_load_columns(orders: pa.Table, source_file: str, snapshot_date: date, loaded_at: datetime) -> pa.Table:
    n = orders.num_rows
    out = orders
    out = out.append_column(TABLE_SCHEMA.field("source_file"), pa.array([source_file] * n, pa.string()))
    out = out.append_column(TABLE_SCHEMA.field("snapshot_date"), pa.array([snapshot_date] * n, pa.date32()))
    out = out.append_column(TABLE_SCHEMA.field("loaded_at"), pa.array([loaded_at] * n, pa.timestamp("us", tz="UTC")))
    return out.cast(TABLE_SCHEMA)


def get_or_create_table(catalog: Catalog, identifier: str, location: str | None) -> Table:
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        kwargs = {"location": location} if location else {}
        return catalog.create_table(
            identifier,
            schema=TABLE_SCHEMA,
            properties={"format-version": "2", "write.parquet.compression-codec": "zstd"},
            **kwargs,
        )


def replace_contents(table: Table, data: pa.Table, properties: dict[str, str]) -> None:
    """Swap the table's contents for `data` in ONE atomic commit, giving one OVERWRITE snapshot.

    PyIceberg's `Table.overwrite()` commits a DELETE snapshot followed by an APPEND snapshot,
    which leaves an empty version in the history. Doing both inside one snapshot producer
    keeps the history to exactly one snapshot per loaded file.
    """
    from pyiceberg.io.pyarrow import _dataframe_to_data_files

    existing = [task.file for task in table.scan().plan_files()]
    with table.transaction() as tx:
        with tx.update_snapshot(snapshot_properties=properties).overwrite() as producer:
            for data_file in existing:
                producer.delete_data_file(data_file)
            for data_file in _dataframe_to_data_files(
                table_metadata=tx.table_metadata, write_uuid=producer.commit_uuid, df=data, io=table.io
            ):
                producer.append_data_file(data_file)


def already_loaded(table: Table, source_file: str) -> bool:
    """True if a snapshot from this exact file already exists (makes re-runs safe)."""
    return any(s.summary and s.summary.get("source_file") == source_file for s in table.snapshots())


def write_snapshot(
    catalog: Catalog,
    identifier: str,
    orders: pa.Table,
    source_file: str,
    snapshot_date: date,
    location: str | None = None,
    loaded_at: datetime | None = None,
) -> dict:
    table = get_or_create_table(catalog, identifier, location)
    if already_loaded(table, source_file):
        return {"status": "skipped", "reason": "file already loaded", "source_file": source_file}

    data = add_load_columns(orders, source_file, snapshot_date, loaded_at or datetime.now(UTC))
    replace_contents(table, data, {"source_file": source_file, "snapshot_date": snapshot_date.isoformat()})
    table.refresh()
    snap = table.current_snapshot()
    return {
        "status": "written",
        "source_file": source_file,
        "snapshot_id": snap.snapshot_id,
        "snapshot_date": snapshot_date.isoformat(),
        "rows": data.num_rows,
        "total_snapshots": len(table.snapshots()),
    }
