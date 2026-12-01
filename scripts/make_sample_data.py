"""Generate sample daily order extracts.

Each file is a full extract of every order as of that day: new orders appear and
existing orders move through statuses. Loading them in order produces one Iceberg
snapshot per day.

    python scripts/make_sample_data.py            # writes sample_data/
"""

import csv
import random
from datetime import date, timedelta
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "sample_data"
START = date(2026, 12, 1)
DAYS = 3
NEW_ORDERS_PER_DAY = [40, 12, 15]
PRODUCTS = {
    "Trail Running Shoes": 129.00,
    "Insulated Water Bottle": 34.50,
    "Merino Wool Socks": 18.00,
    "Headlamp 400lm": 49.99,
    "Packable Rain Jacket": 159.00,
    "Trekking Poles": 89.95,
}
NEXT_STATUS = {"placed": "paid", "paid": "shipped", "shipped": "delivered"}
FIELDS = ["order_id", "order_date", "customer_id", "product", "quantity", "unit_price", "status"]


def main() -> None:
    rng = random.Random(42)
    orders: dict[str, dict] = {}
    OUT.mkdir(exist_ok=True)

    for day in range(DAYS):
        today = START + timedelta(days=day)
        # Existing orders progress (some get cancelled or returned).
        for o in orders.values():
            roll = rng.random()
            if o["status"] in NEXT_STATUS and roll < 0.6:
                o["status"] = NEXT_STATUS[o["status"]]
            elif o["status"] == "placed" and roll > 0.95:
                o["status"] = "cancelled"
            elif o["status"] == "delivered" and roll > 0.9:
                o["status"] = "returned"
        # New orders arrive.
        for _ in range(NEW_ORDERS_PER_DAY[day]):
            oid = f"ORD-{len(orders) + 1:05d}"
            product = rng.choice(list(PRODUCTS))
            orders[oid] = {
                "order_id": oid,
                "order_date": today.isoformat(),
                "customer_id": f"CUST-{rng.randint(1, 60):04d}",
                "product": product,
                "quantity": rng.randint(1, 4),
                "unit_price": f"{PRODUCTS[product]:.2f}",
                "status": "placed",
            }
        write(OUT / f"orders_{today.isoformat()}.csv", orders.values())

    # A deliberately broken file, to see validation fail and the alert email fire.
    bad = [dict(o) for o in list(orders.values())[:5]]
    bad[1]["order_id"] = bad[0]["order_id"]  # duplicate id
    bad[2]["quantity"] = -3  # negative quantity
    bad[3]["status"] = "teleported"  # unknown status
    (OUT / "bad").mkdir(exist_ok=True)
    write(OUT / "bad" / "orders_2026-12-04_broken.csv", bad)


def write(path: Path, rows) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {path.relative_to(OUT.parent)}")


if __name__ == "__main__":
    main()
