"""Tests for the processing job. They use a real Iceberg table backed by a local SQLite catalog,
so snapshots and time travel are exercised exactly as they are on AWS (only the catalog differs)."""

import json
import shutil
from datetime import date
from pathlib import Path

import pyarrow.compute as pc
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from snapshot_job.__main__ import main
from snapshot_job.io import read_orders, snapshot_date_from_name
from snapshot_job.snapshot import write_snapshot
from snapshot_job.validate import check_orders

SAMPLE = Path(__file__).resolve().parent.parent / "sample_data"
DAYS = ["2026-12-01", "2026-12-02", "2026-12-03"]


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}/warehouse")
    cat.create_namespace("demo")
    return cat


def load_day(catalog, day):
    name = f"orders_{day}.csv"
    return write_snapshot(
        catalog, "demo.orders", read_orders(SAMPLE / name), source_file=name, snapshot_date=date.fromisoformat(day)
    )


def test_sample_files_pass_validation():
    for day in DAYS:
        assert check_orders(read_orders(SAMPLE / f"orders_{day}.csv")) == []


def test_broken_file_fails_validation():
    problems = check_orders(read_orders(SAMPLE / "bad" / "orders_2026-12-04_broken.csv"))
    joined = " ".join(problems)
    assert "duplicate" in joined and "quantity" in joined and "teleported" in joined


def test_each_file_becomes_one_snapshot_and_time_travel_works(catalog):
    results = [load_day(catalog, d) for d in DAYS]
    assert [r["rows"] for r in results] == [40, 52, 67]

    table = catalog.load_table("demo.orders")
    snapshots = table.snapshots()
    assert len(snapshots) == 3
    assert [s.summary["source_file"] for s in snapshots] == [f"orders_{d}.csv" for d in DAYS]

    # Current state = latest file.
    assert table.scan().to_arrow().num_rows == 67
    # Time travel: the table exactly as it was after the first load.
    first = table.scan(snapshot_id=snapshots[0].snapshot_id).to_arrow()
    assert first.num_rows == 40
    assert set(first["snapshot_date"].to_pylist()) == {date(2026, 12, 1)}


def test_order_status_history_is_preserved(catalog):
    for d in DAYS:
        load_day(catalog, d)
    table = catalog.load_table("demo.orders")

    def status(snapshot_id, order_id):
        t = table.scan(snapshot_id=snapshot_id, row_filter=f"order_id == '{order_id}'").to_arrow()
        return t["status"][0].as_py()

    ids = [s.snapshot_id for s in table.snapshots()]
    history = [status(i, "ORD-00002") for i in ids]
    assert history[0] == "placed" and len(set(history)) > 1  # the order moved on between days


def test_reloading_same_file_is_skipped(catalog):
    load_day(catalog, DAYS[0])
    again = load_day(catalog, DAYS[0])
    assert again["status"] == "skipped"
    assert len(catalog.load_table("demo.orders").snapshots()) == 1


def test_snapshot_date_from_name():
    assert snapshot_date_from_name("orders_2026-12-02.csv", date(2000, 1, 1)) == date(2026, 12, 2)
    assert snapshot_date_from_name("orders.csv", date(2000, 1, 1)) == date(2000, 1, 1)


def test_cli_validate_writes_report_and_sets_exit_code(tmp_path):
    good_dir, bad_dir = tmp_path / "good", tmp_path / "bad"
    good_dir.mkdir(), bad_dir.mkdir()
    shutil.copy(SAMPLE / "orders_2026-12-01.csv", good_dir)
    shutil.copy(SAMPLE / "bad" / "orders_2026-12-04_broken.csv", bad_dir)

    assert (
        main(
            ["validate", "--input-dir", str(good_dir), "--source-uri", "s3://b/k", "--report-dir", str(tmp_path / "r1")]
        )
        == 0
    )
    assert json.loads((tmp_path / "r1" / "validation.json").read_text())["passed"] is True

    assert (
        main(
            ["validate", "--input-dir", str(bad_dir), "--source-uri", "s3://b/k", "--report-dir", str(tmp_path / "r2")]
        )
        == 1
    )
    assert json.loads((tmp_path / "r2" / "validation.json").read_text())["passed"] is False


def test_rows_are_typed():
    t = read_orders(SAMPLE / "orders_2026-12-01.csv")
    assert pc.sum(t["quantity"]).as_py() > 0
    assert str(t.schema.field("order_date").type) == "date32[day]"
