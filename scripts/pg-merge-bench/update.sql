-- Change :n rows. pattern 'uniform': any row, equally likely. 'recent':
-- rows created in the last 30 days of the data, the usual shape of
-- updated_at (orders get paid, shipped, returned while they are young).
WITH pick AS (
  SELECT id FROM orders
  WHERE :'pattern' = 'uniform'
     OR created_at > (SELECT max(created_at) FROM orders) - interval '30 days'
  ORDER BY random()
  LIMIT :n
)
UPDATE orders o
SET status = 'returned', amount = o.amount + 1, updated_at = clock_timestamp()
FROM pick WHERE o.id = pick.id;
