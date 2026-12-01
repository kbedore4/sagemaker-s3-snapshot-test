"""Data quality checks. Each check returns a list of problems; an empty list means the file is good."""

import pyarrow as pa
import pyarrow.compute as pc

from .schema import ALLOWED_STATUSES

MAX_PROBLEMS_SHOWN = 20


def check_orders(table: pa.Table) -> list[str]:
    problems: list[str] = []

    if table.num_rows == 0:
        return ["File has no rows"]

    for col in ("order_id", "order_date", "customer_id", "status"):
        nulls = table[col].null_count
        if nulls:
            problems.append(f"{col}: {nulls} empty value(s)")

    ids = table["order_id"].drop_null()
    duplicates = len(ids) - len(pc.unique(ids))
    if duplicates:
        problems.append(f"order_id: {duplicates} duplicate value(s)")

    negative_qty = pc.sum(pc.less(table["quantity"], 0)).as_py() or 0
    if negative_qty:
        problems.append(f"quantity: {negative_qty} negative value(s)")

    negative_price = pc.sum(pc.less(table["unit_price"], 0)).as_py() or 0
    if negative_price:
        problems.append(f"unit_price: {negative_price} negative value(s)")

    statuses = set(pc.unique(table["status"].drop_null()).to_pylist())
    unknown = sorted(statuses - ALLOWED_STATUSES)
    if unknown:
        problems.append(f"status: unknown value(s) {unknown[:MAX_PROBLEMS_SHOWN]}")

    return problems
