-- Does punctuality collapse at rush hour, and on which corridors?
select
    route_id,
    any_value(route_name)                                   as route_name,
    departure_hour,
    bool_or(is_peak)                                        as is_peak,
    count(*)                                                as trips,
    round(avg(case when is_on_time then 1.0 else 0.0 end), 4) as on_time_rate,
    round(median(arrival_delay_min), 1)                     as median_delay_min,
    round(quantile_cont(arrival_delay_min, 0.9), 1)         as p90_delay_min,
    round(avg(load_factor), 4)                              as avg_load_factor
from {{ ref('fct_trips') }}
where trip_status = 'operated'
group by route_id, departure_hour
