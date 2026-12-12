-- The CRM sends a full extract every day; the snapshot reads one day at a time.
select user_id, full_name, phone_hash, home_area, tier, corporate_account, signup_date, updated_at,
       cast(dt as date) as extract_date
from {{ source('silver', 'users') }}
