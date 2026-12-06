-- Derived measures and the privacy generalisation: exact timestamps become date + hour.
select
    trip_token,
    batch_id,
    pickup_year_month,
    vendor_key,
    rate_code_key,
    payment_type_key,
    pu_location_id,
    do_location_id,
    pickup_at,
    cast(pickup_at as date)                                            as pickup_date,
    cast(extract(hour from pickup_at) as integer)                      as pickup_hour,
    round(date_diff('second', pickup_at, dropoff_at) / 60.0, 2)        as duration_minutes,
    passenger_count,
    trip_distance,
    case when date_diff('second', pickup_at, dropoff_at) > 0
         then round(trip_distance / (date_diff('second', pickup_at, dropoff_at) / 3600.0), 2)
    end                                                                as avg_speed_mph,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    airport_fee,
    total_amount,
    is_store_and_forward
from {{ ref('stg_tlc__trips') }}
