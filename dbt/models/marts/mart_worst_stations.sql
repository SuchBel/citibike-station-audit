with episodes as (
    select station_id,
           count(*)                                                   as episodes,
           sum(duration_seconds) / 3600.0                             as unusable_hours,
           max(duration_seconds) / 3600.0                             as longest_episode_hours,
           percentile_cont(0.5) within group (order by duration_seconds) / 60.0     as median_episode_minutes,
           count(*) filter (where duration_seconds >= 4 * 3600)       as episodes_4h_plus,
           sum(duration_seconds) filter (where primary_reason = 'empty') / 3600.0   as empty_hours,
           sum(duration_seconds) filter (where primary_reason = 'full') / 3600.0    as full_hours,
           sum(duration_seconds) filter (where primary_reason = 'offline') / 3600.0 as offline_hours
    from {{ ref('fct_unusable_episodes') }}
    group by station_id
),
hours as (
    select station_id,
           sum(unusable_observations)::numeric / sum(observations) as unusable_share
    from {{ ref('fct_station_hour') }}
    group by station_id
)
select e.station_id, d.name, d.region_name, e.episodes, e.unusable_hours, e.longest_episode_hours,
       e.median_episode_minutes, e.episodes_4h_plus,
       coalesce(e.empty_hours, 0) as empty_hours, coalesce(e.full_hours, 0) as full_hours,
       coalesce(e.offline_hours, 0) as offline_hours, h.unusable_share
from episodes e
join hours h using (station_id)
left join {{ ref('dim_station') }} d using (station_id)
