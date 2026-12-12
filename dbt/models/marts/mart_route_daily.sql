-- One row per route per service day: the table an ops manager looks at every morning.
select
    t.route_id,
    any_value(t.route_name)                                              as route_name,
    t.trip_date,
    count(*)                                                             as scheduled_trips,
    count(*) filter (where t.trip_status = 'operated')                   as operated_trips,
    round(avg(case when t.is_on_time then 1.0 else 0.0 end)
          filter (where t.trip_status = 'operated'), 4)                  as on_time_rate,
    round(avg(t.arrival_delay_min), 1)                                   as avg_arrival_delay_min,
    round(quantile_cont(t.arrival_delay_min, 0.9), 1)                    as p90_arrival_delay_min,
    sum(t.seat_capacity)                                                 as seats_offered,
    sum(t.seats_booked)                                                  as seats_booked,
    round(sum(t.seats_booked) / nullif(sum(t.seat_capacity), 0), 4)      as load_factor,
    sum(t.bookings)                                                      as bookings,
    sum(t.cancellations)                                                 as cancellations,
    round(sum(t.cancellations) / nullif(sum(t.bookings), 0), 4)          as cancellation_rate,
    sum(t.no_shows)                                                      as no_shows,
    sum(t.revenue_egp)                                                   as revenue_egp,
    round(sum(t.revenue_egp) / nullif(sum(t.seats_completed), 0), 2)     as revenue_per_completed_seat,
    round(sum(t.avg_rating * t.ratings) / nullif(sum(t.ratings), 0), 2)  as avg_rating
from {{ ref('fct_trips') }} t
group by t.route_id, t.trip_date
