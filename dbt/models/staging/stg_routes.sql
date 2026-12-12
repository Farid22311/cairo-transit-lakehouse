select route_id, route_name, vehicle_type, base_fare_egp, base_minutes, n_stops,
       origin_stop_id, destination_stop_id, stops as stop_sequence
from {{ source('gold', 'dim_routes') }}
