"""Writes raw.yellow_trips the way dlt does (PyIceberg appends of pyarrow
batches): NYC-taxi-shaped rows, many times DuckDB's memory limit."""

import sys

import duckdb
from readers import catalog

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 20_000_000
BATCH = 1_000_000

SQL = """
SELECT
  (random() * 2)::BIGINT + 1 AS vendor_id,
  TIMESTAMPTZ '2022-01-01 00:00:00+00' + to_seconds((i * 4.7)::BIGINT) AS tpep_pickup_datetime,
  TIMESTAMPTZ '2022-01-01 00:00:00+00' + to_seconds((i * 4.7)::BIGINT + 60 + (random() * 3000)::BIGINT) AS tpep_dropoff_datetime,
  (random() * 4)::BIGINT AS passenger_count,
  round(random() * 20, 2) AS trip_distance,
  1::BIGINT AS ratecode_id,
  'N' AS store_and_fwd_flag,
  (random() * 265)::BIGINT AS pu_location_id,
  (random() * 265)::BIGINT AS do_location_id,
  (random() * 4)::BIGINT AS payment_type,
  round(random() * 80, 2) AS fare_amount,
  round(random() * 3, 2) AS extra,
  0.5 AS mta_tax,
  round(random() * 15, 2) AS tip_amount,
  round(random() * 7, 2) AS tolls_amount,
  1.0 AS improvement_surcharge,
  round(random() * 120, 2) AS total_amount,
  2.5 AS congestion_surcharge,
  0.0 AS airport_fee,
  '1734000000.123456' AS _dlt_load_id,
  md5(i::VARCHAR)[:14] AS _dlt_id,
  0.0 AS cbd_congestion_fee
FROM range($lo, $hi) t(i)
"""

con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")
cat = catalog()
cat.create_namespace_if_not_exists("raw")
table = None
for lo in range(0, ROWS, BATCH):
    batch = con.sql(
        SQL, params={"lo": lo, "hi": min(lo + BATCH, ROWS)}
    ).to_arrow_table()
    if table is None:
        table = cat.create_table("raw.yellow_trips", schema=batch.schema)
    table.append(batch)
print(f"raw.yellow_trips: {ROWS} rows")
