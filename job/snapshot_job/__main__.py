"""Entry point for the SageMaker Processing steps.

    python -m snapshot_job validate --input-dir DIR --source-uri S3_URI [--report-dir DIR]
    python -m snapshot_job write    --input-dir DIR --source-uri S3_URI

`write` reads its Iceberg settings from environment variables set by the pipeline:
GLUE_DATABASE, TABLE_NAME, WAREHOUSE_URI, AWS_REGION, METRICS_NAMESPACE, PIPELINE_NAME.
"""

import argparse
import json
import logging
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

from .io import find_csv, read_orders, snapshot_date_from_name
from .validate import check_orders

log = logging.getLogger("snapshot_job")


def put_metrics(metrics: dict[str, float]) -> None:
    """Publish custom metrics to CloudWatch. Skipped when METRICS_NAMESPACE is unset (local runs)."""
    namespace = os.environ.get("METRICS_NAMESPACE")
    if not namespace:
        return
    import boto3

    dims = [{"Name": "PipelineName", "Value": os.environ.get("PIPELINE_NAME", "unknown")}]
    try:
        boto3.client("cloudwatch").put_metric_data(
            Namespace=namespace,
            MetricData=[{"MetricName": k, "Value": v, "Unit": "Count", "Dimensions": dims} for k, v in metrics.items()],
        )
    except Exception:  # metrics must never fail the load
        log.exception("Could not publish metrics")


def cmd_validate(args: argparse.Namespace) -> int:
    path = find_csv(args.input_dir)
    try:
        orders = read_orders(path)
        problems = check_orders(orders)
        rows = orders.num_rows
    except Exception as exc:  # unreadable file counts as a validation failure
        problems, rows = [f"Could not read file: {exc}"], 0

    report = {"source_uri": args.source_uri, "rows": rows, "passed": not problems, "problems": problems}
    log.info("Validation report: %s", json.dumps(report))
    if args.report_dir:
        Path(args.report_dir).mkdir(parents=True, exist_ok=True)
        Path(args.report_dir, "validation.json").write_text(json.dumps(report, indent=2))

    put_metrics({"RowsValidated": rows, "ValidationFailed": 0 if not problems else 1})
    if problems:
        log.error("Validation failed: %s", "; ".join(problems))
        return 1
    return 0


def glue_catalog():
    from pyiceberg.catalog import load_catalog

    region = os.environ["AWS_REGION"]
    return load_catalog("glue", **{"type": "glue", "glue.region": region, "s3.region": region})


def cmd_write(args: argparse.Namespace) -> int:
    from .snapshot import write_snapshot

    path = find_csv(args.input_dir)
    orders = read_orders(path)
    source_file = args.source_uri.rsplit("/", 1)[-1]
    database, table = os.environ["GLUE_DATABASE"], os.environ["TABLE_NAME"]
    warehouse = os.environ["WAREHOUSE_URI"].rstrip("/")

    result = write_snapshot(
        glue_catalog(),
        f"{database}.{table}",
        orders,
        source_file=source_file,
        snapshot_date=snapshot_date_from_name(source_file, default=datetime.now(UTC).date()),
        location=f"{warehouse}/{database}/{table}",
    )
    log.info("Result: %s", json.dumps(result))
    if result["status"] == "written":
        put_metrics({"RowsWritten": result["rows"], "SnapshotsWritten": 1})
    return 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(prog="snapshot_job")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("validate", "write"):
        p = sub.add_parser(name)
        p.add_argument("--input-dir", required=True)
        p.add_argument("--source-uri", required=True)
        if name == "validate":
            p.add_argument("--report-dir")
    args = parser.parse_args(argv)
    return cmd_validate(args) if args.command == "validate" else cmd_write(args)


if __name__ == "__main__":
    sys.exit(main())
