-- SCD2 zone dimension. The first version is back-dated so every historical trip resolves.
with versions as (
    select *, row_number() over (partition by location_id order by dbt_valid_from) as version_number
    from {{ ref('zones_snapshot') }}
)
select
    {{ surrogate_key(['location_id', 'dbt_valid_from']) }}         as zone_sk,
    location_id,
    borough,
    zone_name,
    service_zone,
    service_zone = 'Airports'                                     as is_airport,
    case when version_number = 1 then cast('1900-01-01' as timestamp)
         else dbt_valid_from end                                  as valid_from,
    dbt_valid_to                                                  as valid_to,
    dbt_valid_to = cast('9999-12-31' as timestamp)                as is_current,
    version_number
from versions
