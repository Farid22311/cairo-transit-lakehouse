select stop_id, stop_name, area, lat, lon
from {{ source('gold', 'dim_stops') }}
