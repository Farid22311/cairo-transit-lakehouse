-- Revenue must be identical whether you sum it at trip grain or booking grain.
with by_trip as (select sum(revenue_egp) as r from {{ ref('fct_trips') }}),
     by_booking as (
        select sum(fare_egp) as r from {{ ref('fct_bookings') }} b
        where is_revenue and trip_id in (select trip_id from {{ ref('fct_trips') }})
     )
select * from by_trip, by_booking
where abs(by_trip.r - by_booking.r) > 0.01
