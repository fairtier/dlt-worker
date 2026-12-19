-- An orders table of :rows rows, one every 6 seconds from 2024-01-01, so
-- 10M rows span ~23 months. created_at = updated_at until a row changes.
DROP TABLE IF EXISTS orders;
CREATE TABLE orders (
  id          bigint PRIMARY KEY,
  customer_id integer NOT NULL,
  status      text NOT NULL,
  amount      numeric(12, 2) NOT NULL,
  currency    char(3) NOT NULL,
  quantity    integer NOT NULL,
  sku         text NOT NULL,
  note        text,
  created_at  timestamptz NOT NULL,
  updated_at  timestamptz NOT NULL
);
INSERT INTO orders
SELECT g,
       (random() * 200000)::int,
       (ARRAY['new', 'paid', 'shipped', 'delivered', 'returned'])[1 + g % 5],
       round((random() * 1000)::numeric, 2),
       'EUR',
       1 + g % 7,
       'SKU-' || lpad((g % 50000)::text, 6, '0'),
       md5(g::text),
       ts, ts
FROM generate_series(1, :rows) g,
     LATERAL (SELECT timestamptz '2024-01-01 00:00:00+00' + g * interval '6 seconds' AS ts) t;
CREATE INDEX orders_updated_at ON orders (updated_at);
VACUUM ANALYZE orders;
SELECT count(*) AS rows, pg_size_pretty(pg_total_relation_size('orders')) AS size FROM orders;
