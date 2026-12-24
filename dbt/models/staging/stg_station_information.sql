select station_id, name, lat, lon, capacity, region_id
from {{ source('raw', 'station_information') }}
