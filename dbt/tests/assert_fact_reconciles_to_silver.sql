-- Per month, fact_trips must hold exactly the Silver rows and revenue (no loss, no duplicates).
with silver as (
    select pickup_year_month, count(*) as trips, sum(total_amount) as revenue
    from {{ ref('stg_tlc__trips') }} group by 1
), fact as (
    select pickup_year_month, count(*) as trips, sum(total_amount) as revenue
    from {{ ref('fact_trips') }} group by 1
)
select coalesce(s.pickup_year_month, f.pickup_year_month) as pickup_year_month,
       s.trips as silver_trips, f.trips as fact_trips, s.revenue as silver_revenue,
       f.revenue as fact_revenue
from silver s full outer join fact f using (pickup_year_month)
where s.trips is distinct from f.trips or abs(s.revenue - f.revenue) > 0.01
   or s.revenue is null or f.revenue is null
