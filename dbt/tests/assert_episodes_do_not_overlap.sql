select *
from (
    select station_id, episode_start_at, episode_end_at,
           lead(episode_start_at) over (partition by station_id order by episode_start_at) as next_start
    from {{ ref('fct_unusable_episodes') }}
) e
where next_start < episode_end_at or episode_end_at < episode_start_at
