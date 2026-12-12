{{
  config(
    materialized='incremental',
    unique_key='booking_id',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
  )
}}
-- Incremental: bookings keep changing for ~3 days (late events, ratings), so each
-- run re-merges a 3-day trailing window instead of only "new" rows.
select
    booking_id, user_id, trip_id, trip_date, route_id, pickup_stop_id, dropoff_stop_id,
    seats, fare_egp, payment_method, promo_code, used_promo, app_version, device_os,
    booked_at, cancelled_at, completed_at, booking_status, cancel_reason, rating, is_revenue,
    lead_time_min,
    user_tier_at_booking, user_home_area_at_booking, corporate_account_at_booking
from {{ ref('int_bookings_enriched') }} e
{% if is_incremental() %}
where trip_date >= (select max(trip_date) - interval 3 day from {{ this }})
{% endif %}
