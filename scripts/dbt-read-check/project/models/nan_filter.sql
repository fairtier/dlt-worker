{{ config(materialized='table') }}
-- floats is written by PyIceberg (pyarrow), whose Parquet statistics leave NaN
-- out of min/max and carry no NaN count. Values are 1, 2, 3 and two NaN; DuckDB
-- orders NaN above every number, so both counts are 2. The filters are WHERE
-- clauses so that DuckDB pushes them into the scan, where the statistics prune.
select
  (select count(*) from {{ source('raw', 'floats') }} where x > 100) as above_100,
  (select count(*) from {{ source('raw', 'floats') }} where isnan(x)) as nans
