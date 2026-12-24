{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['station_id', 'hour_at'],
    indexes=[{'columns': ['station_id', 'hour_at']}, {'columns': ['hour_at']}]
) }}

select
    station_id,
    date_trunc('hour', observed_at)                 as hour_at,
    count(*)                                        as observations,
    count(*) filter (where is_empty)                as empty_observations,
    count(*) filter (where is_full)                 as full_observations,
    count(*) filter (where is_offline)              as offline_observations,
    count(*) filter (where is_unusable)             as unusable_observations,
    max(observed_at)                                as max_observed_at,
    max(polled_at)                                  as max_polled_at
from {{ ref('stg_station_status') }}
{% if is_incremental() %}
where observed_at >= (
    select date_trunc('hour', coalesce(max(max_observed_at), '-infinity')
                      - interval '{{ var("late_arrival_minutes") }} minutes')
    from {{ this }})
{% endif %}
group by 1, 2
