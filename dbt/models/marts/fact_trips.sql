{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='pickup_year_month',
        on_schema_change='fail'
    )
}}
-- Grain: one row per valid trip. Partition-replace incremental: each selected month is
-- deleted and re-inserted whole, so re-runs and backfills are idempotent.
with trips as (
    select * from {{ ref('int_trips__enriched') }}
    where {{ partitions_to_process(ref('stg_tlc__trips')) }}
)
select
    t.trip_token,
    t.pickup_year_month,
    t.batch_id,
    cast(strftime(t.pickup_date, '%Y%m%d') as integer)  as pickup_date_key,
    t.pickup_hour,
    t.vendor_key,
    t.rate_code_key,
    t.payment_type_key,
    pu.zone_sk                                          as pickup_zone_sk,
    dz.zone_sk                                          as dropoff_zone_sk,
    t.passenger_count,
    t.trip_distance,
    t.duration_minutes,
    t.avg_speed_mph,
    t.fare_amount,
    t.extra,
    t.mta_tax,
    t.tip_amount,
    t.tolls_amount,
    t.improvement_surcharge,
    t.congestion_surcharge,
    t.airport_fee,
    t.total_amount,
    coalesce(pu.is_airport or dz.is_airport, false)     as is_airport_trip
from trips t
left join {{ ref('dim_zone') }} pu
    on pu.location_id = t.pu_location_id
   and t.pickup_at >= pu.valid_from and t.pickup_at < pu.valid_to
left join {{ ref('dim_zone') }} dz
    on dz.location_id = t.do_location_id
   and t.pickup_at >= dz.valid_from and t.pickup_at < dz.valid_to
