select
    t.*,
    r.route_name,
    case
        when t.trip_status <> 'operated'        then 'cancelled'
        when t.arrival_delay_min <= 0           then 'early_or_exact'
        when t.arrival_delay_min <= {{ var('on_time_threshold_min') }} then 'on_time'
        when t.arrival_delay_min <= 15          then 'late_5_15'
        else 'late_15_plus'
    end as punctuality_band
from {{ ref('stg_trip_performance') }} t
left join {{ ref('stg_routes') }} r using (route_id)
