{#-
  Gaps and islands. An episode is a run of consecutive unusable observations of one station.
  It ends at the first usable observation; a silence longer than max_gap_seconds also ends it.
  Incremental runs recompute each station from the earlier of (newest data - late window) and
  the start of any episode still touching that window.
-#}
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['station_id', 'episode_start_at'],
    indexes=[{'columns': ['station_id', 'episode_start_at']}, {'columns': ['episode_end_at']}],
    post_hook="delete from {{ this }} t using (select distinct station_id, recompute_from from {{ this }} where build_id = '{{ invocation_id }}') n where t.station_id = n.station_id and t.build_id <> '{{ invocation_id }}' and t.episode_start_at >= n.recompute_from"
) }}

{%- set gap = "interval '" ~ var('max_gap_seconds') ~ " seconds'" %}

with newest as (
    select max(feed_updated_at) as max_observed_at from {{ source('raw', 'station_status') }}
),

{% if is_incremental() %}
watermark as (
    select coalesce(max(max_observed_at) - interval '{{ var("late_arrival_minutes") }} minutes',
                    '-infinity') as late_from
    from {{ this }}
),
stations as (
    select distinct r.station_id
    from {{ source('raw', 'station_status') }} r, watermark w
    where r.feed_updated_at >= w.late_from
),
boundaries as (
    select s.station_id,
           least(w.late_from, coalesce(min(e.episode_start_at), w.late_from)) as recompute_from
    from stations s
    cross join watermark w
    left join {{ this }} e
        on e.station_id = s.station_id and e.episode_end_at >= w.late_from - {{ gap }}
    group by s.station_id, w.late_from
),
{% else %}
boundaries as (
    select distinct station_id, '-infinity'::timestamptz as recompute_from
    from {{ source('raw', 'station_status') }}
),
{% endif %}

observations as (
    select b.recompute_from, o.*
    from boundaries b
    cross join lateral (
        select station_id, observed_at, is_empty, is_full, is_offline, is_unusable
        from {{ ref('stg_station_status') }} s
        where s.station_id = b.station_id and s.observed_at >= b.recompute_from
    ) o
),

marked as (
    select *,
           lag(is_unusable) over w  as previous_unusable,
           lag(observed_at) over w  as previous_at,
           lead(observed_at) over w as next_at
    from observations
    window w as (partition by station_id order by observed_at)
),

islands as (
    select *,
           sum(case when is_unusable and (previous_unusable is distinct from true
                                          or observed_at - previous_at > {{ gap }})
                    then 1 else 0 end)
               over (partition by station_id order by observed_at) as island
    from marked
),

grouped as (
    select
        station_id,
        recompute_from,
        min(observed_at)                                   as episode_start_at,
        max(observed_at)                                   as last_unusable_at,
        (array_agg(next_at order by observed_at desc))[1]  as next_at,
        count(*)                                           as observations,
        count(*) filter (where is_empty)                   as empty_observations,
        count(*) filter (where is_full)                    as full_observations,
        count(*) filter (where is_offline)                 as offline_observations
    from islands
    where is_unusable
    group by station_id, recompute_from, island
),

ended as (
    select g.*,
        case
            when next_at - last_unusable_at <= {{ gap }} then 'recovered'
            when next_at is not null then 'data_gap'
            when n.max_observed_at - last_unusable_at <= {{ gap }} then 'open'
            else 'data_gap'
        end as end_reason,
        case when next_at - last_unusable_at <= {{ gap }} then next_at else last_unusable_at end
            as episode_end_at,
        n.max_observed_at
    from grouped g cross join newest n
)

select
    station_id,
    episode_start_at,
    episode_end_at,
    extract(epoch from episode_end_at - episode_start_at)::bigint as duration_seconds,
    end_reason,
    case
        when offline_observations * 2 >= observations then 'offline'
        when empty_observations >= full_observations then 'empty'
        else 'full'
    end as primary_reason,
    observations,
    empty_observations,
    full_observations,
    offline_observations,
    recompute_from,
    max_observed_at,
    '{{ invocation_id }}'::text as build_id
from ended
