-- How much unusable time would a "four uninterrupted hours" rule never see?
-- The rule itself comes from a single news report; see the README.
select
    station_id,
    count(*)                                                                      as episodes,
    count(*) filter (where duration_seconds >= 4 * 3600)                          as episodes_4h_plus,
    sum(duration_seconds) / 3600.0                                                as unusable_hours,
    coalesce(sum(duration_seconds) filter (where duration_seconds >= 4 * 3600), 0) / 3600.0
                                                                                  as hours_in_4h_plus,
    coalesce(sum(duration_seconds) filter (where duration_seconds < 4 * 3600), 0) / 3600.0
                                                                                  as hours_below_threshold
from {{ ref('fct_unusable_episodes') }}
group by station_id
