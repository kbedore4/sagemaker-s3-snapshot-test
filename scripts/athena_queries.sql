-- Run these in the Athena console (Region us-east-2) with workgroup "orders-snapshot-dev".
-- Table: orders_snapshot_dev.orders  (Apache Iceberg)

-- 1. Current state of all orders (the latest snapshot)
SELECT status, count(*) AS orders, sum(quantity * unit_price) AS revenue
FROM orders_snapshot_dev.orders
GROUP BY status
ORDER BY orders DESC;

-- 2. Every snapshot: when it was made and which file it came from
SELECT committed_at, snapshot_id, operation,
       summary['source_file']   AS source_file,
       summary['total-records'] AS rows
FROM "orders_snapshot_dev"."orders$snapshots"
ORDER BY committed_at;

-- 3. Time travel: the table as it was at a point in time (use a committed_at value from query 2)
SELECT status, count(*) AS orders
FROM orders_snapshot_dev.orders
FOR TIMESTAMP AS OF TIMESTAMP '2026-12-01 23:59:59 UTC'
GROUP BY status;

-- 4. Time travel by snapshot id (paste one from query 2)
-- SELECT * FROM orders_snapshot_dev.orders FOR VERSION AS OF 1234567890123456789 LIMIT 20;

-- 5. How one order changed across snapshots
-- (run query 2, then compare the same order in two versions)
-- SELECT 'before' AS v, status FROM orders_snapshot_dev.orders FOR VERSION AS OF <first_id>  WHERE order_id = 'ORD-00002'
-- UNION ALL
-- SELECT 'after'  AS v, status FROM orders_snapshot_dev.orders FOR VERSION AS OF <latest_id> WHERE order_id = 'ORD-00002';
