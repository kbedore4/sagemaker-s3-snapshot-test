"""Shape of the orders data: what the CSV must contain and how it is stored."""

import pyarrow as pa

# Columns every incoming CSV must have, with the type each is parsed as.
SOURCE_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("order_date", pa.date32()),
        pa.field("customer_id", pa.string()),
        pa.field("product", pa.string()),
        pa.field("quantity", pa.int32()),
        pa.field("unit_price", pa.float64()),
        pa.field("status", pa.string()),
    ]
)

# Columns the pipeline adds to every row it loads.
LOAD_FIELDS = [
    pa.field("source_file", pa.string()),
    pa.field("snapshot_date", pa.date32()),
    pa.field("loaded_at", pa.timestamp("us", tz="UTC")),
]

TABLE_SCHEMA = pa.schema(list(SOURCE_SCHEMA) + LOAD_FIELDS)

ALLOWED_STATUSES = {"placed", "paid", "shipped", "delivered", "cancelled", "returned"}
