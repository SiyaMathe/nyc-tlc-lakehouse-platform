select a.location_id
from {{ ref('dim_zone') }} a
join {{ ref('dim_zone') }} b
  on a.location_id = b.location_id and a.zone_sk <> b.zone_sk
 and a.valid_from < b.valid_to and b.valid_from < a.valid_to
