-- The dashboard aggregate must add back up to the fact table.
select f.pickup_year_month
from (select pickup_year_month, count(*) n, sum(total_amount) r from {{ ref('fact_trips') }} group by 1) f
full outer join (select pickup_year_month, sum(trips) n, sum(revenue) r from {{ ref('agg_zone_daily') }} group by 1) a
  using (pickup_year_month)
where f.n is distinct from a.n or abs(f.r - a.r) > 0.01 or f.r is null or a.r is null
