{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='pickup_year_month'
    )
}}
-- Pre-aggregated daily zone revenue: dashboards read ~30k rows instead of scanning millions.
select
    pickup_year_month,
    max(batch_id)                                   as batch_id,
    pickup_date_key,
    pickup_zone_sk,
    count(*)                                        as trips,
    sum(total_amount)                               as revenue,
    sum(tip_amount)                                 as tips,
    round(avg(trip_distance), 2)                    as avg_distance_miles,
    round(avg(duration_minutes), 2)                 as avg_duration_minutes,
    sum(case when is_airport_trip then 1 else 0 end) as airport_trips
from {{ ref('fact_trips') }}
where {{ partitions_to_process(ref('fact_trips')) }}
group by pickup_year_month, pickup_date_key, pickup_zone_sk
