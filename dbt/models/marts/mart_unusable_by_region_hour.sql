select
    coalesce(d.region_name, 'Unknown')                                          as region_name,
    extract(hour from h.hour_at at time zone 'America/New_York')::int           as local_hour,
    sum(h.observations)                                                         as observations,
    sum(h.unusable_observations)                                                as unusable_observations,
    sum(h.unusable_observations)::numeric / sum(h.observations)                 as unusable_share
from {{ ref('fct_station_hour') }} h
left join {{ ref('dim_station') }} d using (station_id)
group by 1, 2
