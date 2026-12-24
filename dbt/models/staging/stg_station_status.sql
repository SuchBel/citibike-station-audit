-- One row per station per feed snapshot. Polling the same snapshot twice gives two raw rows
-- (different polled_at); only the first one is kept here.
select distinct on (station_id, feed_updated_at)
    station_id,
    feed_updated_at                                                          as observed_at,
    polled_at,
    case when last_reported > to_timestamp(86400) then last_reported end     as last_reported_at,
    num_bikes_available,
    num_ebikes_available,
    num_bikes_disabled,
    num_docks_available,
    num_docks_disabled,
    not (is_installed and is_renting and is_returning)                       as is_offline,
    num_bikes_available = 0                                                  as is_empty,
    num_docks_available = 0                                                  as is_full,
    (not (is_installed and is_renting and is_returning)
        or num_bikes_available = 0 or num_docks_available = 0)               as is_unusable
from {{ source('raw', 'station_status') }}
order by station_id, feed_updated_at, polled_at
