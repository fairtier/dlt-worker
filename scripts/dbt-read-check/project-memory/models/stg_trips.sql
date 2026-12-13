-- The shape of the demo's NYC taxi staging model: a filtered scan of a
-- dlt-loaded table many times DuckDB's memory limit, written to a new table.
select
    tpep_pickup_datetime                                        as pickup_at,
    tpep_dropoff_datetime                                       as dropoff_at,
    cast(tpep_pickup_datetime as date)                          as pickup_date,
    extract(hour from tpep_pickup_datetime)                     as pickup_hour,
    dayname(tpep_pickup_datetime)                               as pickup_weekday,
    pu_location_id,
    do_location_id,
    passenger_count,
    trip_distance,
    date_diff('second', tpep_pickup_datetime,
              tpep_dropoff_datetime) / 60.0                     as trip_minutes,
    payment_type,
    case payment_type
        when 1 then 'Credit card'
        when 2 then 'Cash'
        when 3 then 'No charge'
        when 4 then 'Dispute'
        else 'Other'
    end                                                         as payment_type_name,
    fare_amount,
    tip_amount,
    tolls_amount,
    congestion_surcharge,
    total_amount,
    case when fare_amount > 0
         then tip_amount / fare_amount end                      as tip_ratio
from {{ source('raw', 'yellow_trips') }}
where tpep_pickup_datetime >= '2022-01-01'
  and tpep_pickup_datetime <  '2025-01-01'
  and tpep_dropoff_datetime > tpep_pickup_datetime
  and date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) between 30 and 4 * 3600
  and trip_distance between 0.05 and 200
  and fare_amount between 0 and 2000
  and total_amount >= 0
