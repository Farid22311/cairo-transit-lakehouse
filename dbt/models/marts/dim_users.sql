-- Current view of each user + how many times their segment changed.
select
    user_id, full_name, home_area, tier, corporate_account, signup_date,
    dbt_valid_from as current_since,
    count(*) over (partition by user_id) - 1 as attribute_changes
from {{ ref('snap_users') }}
qualify dbt_valid_to is null
