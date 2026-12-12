-- A user can never have two overlapping versions in the SCD2 history.
select a.user_id
from {{ ref('snap_users') }} a
join {{ ref('snap_users') }} b
  on a.user_id = b.user_id
 and a.dbt_scd_id <> b.dbt_scd_id
 and a.dbt_valid_from < coalesce(b.dbt_valid_to, timestamp '9999-12-31')
 and b.dbt_valid_from < coalesce(a.dbt_valid_to, timestamp '9999-12-31')
