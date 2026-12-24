-- Region names are from the operator's system_regions feed; these three have stations.
select station_id, name, lat, lon, capacity, coalesce(region_id, 'unknown') as region_id,
       case region_id when '71' then 'New York City' when '70' then 'Jersey City'
                      when '311' then 'Hoboken' else 'Unknown' end as region_name
from {{ ref('stg_station_information') }}
