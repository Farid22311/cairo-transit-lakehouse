-- Point-in-time join: attach the user's tier / home area *as they were when the
-- booking was made* (SCD2), not as they are today.
with bookings as (
    select * from {{ ref('stg_bookings') }}
),
users_history as (
    select user_id, tier, home_area, corporate_account, dbt_valid_from, dbt_valid_to
    from {{ ref('snap_users') }}
)
select
    b.*,
    coalesce(u.tier, 'unknown')            as user_tier_at_booking,
    coalesce(u.home_area, 'unknown')       as user_home_area_at_booking,
    u.corporate_account                    as corporate_account_at_booking,
    date_diff('minute', b.booked_at, t.scheduled_departure) as lead_time_min
from bookings b
left join {{ ref('stg_trip_performance') }} t on b.trip_id = t.trip_id
left join users_history u
    on  b.user_id = u.user_id
    and b.booked_at >= u.dbt_valid_from
    and b.booked_at <  coalesce(u.dbt_valid_to, timestamp '9999-12-31')
