-- Revenue split by the rider's tier *at the time of booking* (thanks to the SCD2 snapshot).
select
    {{ service_week('trip_date') }}               as week,       -- Sunday-start work week
    user_tier_at_booking                             as tier,
    payment_method,
    count(*)                                         as bookings,
    count(*) filter (where is_revenue)               as paid_bookings,
    sum(case when is_revenue then fare_egp else 0 end) as revenue_egp,
    round(avg(case when used_promo then 1.0 else 0.0 end), 4) as promo_share
from {{ ref('fct_bookings') }}
group by 1, 2, 3
