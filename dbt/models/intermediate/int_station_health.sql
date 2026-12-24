-- Reconciliation and staleness flags. Capacity is the latest published value.
select
    s.station_id,
    s.observed_at,
    s.num_bikes_available,
    i.capacity,
    i.capacity - (s.num_bikes_available + s.num_bikes_disabled
                  + s.num_docks_available + s.num_docks_disabled)       as capacity_gap,
    s.observed_at - s.last_reported_at > interval '5 minutes'           as is_stale_reported
from {{ ref('stg_station_status') }} s
left join {{ ref('stg_station_information') }} i using (station_id)
