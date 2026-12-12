-- Weekly cohort retention: of riders whose first completed ride was in week W,
-- what share rode again in week W+n?
with rides as (
    select distinct user_id, date_trunc('week', trip_date) as ride_week
    from {{ ref('fct_bookings') }}
    where booking_status = 'completed'
),
first_ride as (
    select user_id, min(ride_week) as cohort_week from rides group by user_id
),
activity as (
    select f.cohort_week, date_diff('week', f.cohort_week, r.ride_week) as week_number, r.user_id
    from rides r join first_ride f using (user_id)
),
cohort_size as (
    select cohort_week, count(*) as cohort_users from first_ride group by cohort_week
)
select
    a.cohort_week,
    c.cohort_users,
    a.week_number,
    count(distinct a.user_id)                                   as active_users,
    round(count(distinct a.user_id) / c.cohort_users, 4)        as retention_rate
from activity a join cohort_size c using (cohort_week)
group by a.cohort_week, c.cohort_users, a.week_number
