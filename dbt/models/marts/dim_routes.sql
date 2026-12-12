select
    r.route_id, r.route_name, r.vehicle_type, r.base_fare_egp, r.base_minutes, r.n_stops,
    o.area as origin_area, d.area as destination_area, r.stop_sequence
from {{ ref('stg_routes') }} r
left join {{ ref('stg_stops') }} o on r.origin_stop_id = o.stop_id
left join {{ ref('stg_stops') }} d on r.destination_stop_id = d.stop_id
