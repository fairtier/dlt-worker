-- A second big write next to stg_trips: dbt builds two models at once
-- (the profile's threads), so two Iceberg writers share DuckDB's memory.
select
    pu_location_id,
    do_location_id,
    tpep_pickup_datetime,
    fare_amount,
    _dlt_id
from {{ source('raw', 'yellow_trips') }}
where pu_location_id < 200
