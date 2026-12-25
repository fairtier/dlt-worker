-- A wide table of :rows rows: the orders columns an update changes (id,
-- status, amount, created_at, updated_at), then 60 more: 20 short texts, 15
-- numerics, 15 integers, 10 timestamps. ~1 KB a row in Arrow, ~6 times an
-- orders row: the case that has the least headroom at 640Mi.
DROP TABLE IF EXISTS wide;
SELECT set_config('bench.rows', :'rows', false);
DO $$
DECLARE
  cols text := '';
  vals text := '';
BEGIN
  FOR i IN 1..20 LOOP
    cols := cols || format(', t%s text', i);
    vals := vals || format(', md5((g * %s)::text) || ''-'' || (g %% 977)', i);
  END LOOP;
  FOR i IN 1..15 LOOP
    cols := cols || format(', n%s numeric(14, 4)', i);
    vals := vals || format(', round((g %% 100003) * %s / 7.0, 4)', i);
  END LOOP;
  FOR i IN 1..15 LOOP
    cols := cols || format(', i%s bigint', i);
    vals := vals || format(', g * %s + %s', i, i);
  END LOOP;
  FOR i IN 1..10 LOOP
    cols := cols || format(', ts%s timestamptz', i);
    vals := vals || format(', ts - interval ''%s hours''', i);
  END LOOP;
  EXECUTE format(
    'CREATE TABLE wide (id bigint PRIMARY KEY, status text NOT NULL,'
    ' amount numeric(12, 2) NOT NULL, created_at timestamptz NOT NULL,'
    ' updated_at timestamptz NOT NULL%s)', cols);
  EXECUTE format(
    'INSERT INTO wide SELECT g, (ARRAY[''new'', ''paid'', ''shipped''])[1 + g %% 3],'
    ' round((random() * 1000)::numeric, 2), ts, ts%s'
    ' FROM generate_series(1, %s) g,'
    ' LATERAL (SELECT timestamptz ''2024-01-01 00:00:00+00'' + g * interval ''6 seconds'' AS ts) t',
    vals, current_setting('bench.rows'));
END $$;
CREATE INDEX wide_updated_at ON wide (updated_at);
VACUUM ANALYZE wide;
SELECT count(*) AS rows, pg_size_pretty(pg_total_relation_size('wide')) AS size FROM wide;
