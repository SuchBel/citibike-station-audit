{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key=['hour_at']) }}

with bounds as (
    {% if is_incremental() %}
    select date_trunc('hour', coalesce(max(max_observed_at), '-infinity')
                      - interval '{{ var("late_arrival_minutes") }} minutes') as from_at
    from {{ this }}
    {% else %}
    select '-infinity'::timestamptz as from_at
    {% endif %}
),
health as (
    select h.*,
           abs(h.num_bikes_available - lag(h.num_bikes_available)
               over (partition by h.station_id order by h.observed_at)) as bike_change
    from {{ ref('int_station_health') }} h, bounds b
    -- one extra hour so the first observation in range has a predecessor
    where h.observed_at >= b.from_at - interval '1 hour'
)
select
    date_trunc('hour', observed_at)                                                  as hour_at,
    count(*)                                                                         as snapshots,
    count(*) filter (where capacity_gap <> 0)                                        as not_exact,
    count(*) filter (where abs(capacity_gap) > {{ var('reconcile_tolerance') }})     as fails_reconciliation,
    count(*) filter (where capacity_gap is null)                                     as no_capacity,
    count(*) filter (where is_stale_reported)                                        as stale_reported,
    count(*) filter (where bike_change >= {{ var('jump_bikes') }})                   as sudden_jumps,
    max(observed_at)                                                                 as max_observed_at
from health, bounds
where observed_at >= bounds.from_at
group by 1
