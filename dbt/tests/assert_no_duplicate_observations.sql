select station_id, observed_at
from {{ ref('stg_station_status') }}
where observed_at > now() - interval '{{ var("test_window_hours") }} hours'
group by 1, 2
having count(*) > 1
