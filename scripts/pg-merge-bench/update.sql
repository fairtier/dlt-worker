-- Change :n rows of table :tbl. pattern 'uniform': any row, equally likely. 'recent':
-- rows created in the last 30 days of the data, the usual shape of
-- updated_at (orders get paid, shipped, returned while they are young).
--
-- The rows are changed one after another in random order, as an
-- application's updates arrive: that order is the one they come back in
-- (by updated_at, or in heap order, where each new row version is appended),
-- and the order decides how many data files each 1,000-row upsert touches.
-- A hash join would change them in key order instead, which makes every
-- batch touch one or two files: the best case, not the usual one.
SET enable_hashjoin = off;
SET enable_mergejoin = off;
WITH pick AS MATERIALIZED (
  SELECT id FROM :"tbl"
  WHERE :'pattern' = 'uniform'
     OR created_at > (SELECT max(created_at) FROM :"tbl") - interval '30 days'
  ORDER BY random()
  LIMIT :n
)
UPDATE :"tbl" o
SET status = 'returned', amount = o.amount + 1, updated_at = clock_timestamp()
FROM pick WHERE o.id = pick.id;
