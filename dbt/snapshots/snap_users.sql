{% snapshot snap_users %}
{{
    config(
      target_schema='snapshots',
      unique_key='user_id',
      strategy='timestamp',
      updated_at='updated_at'
    )
}}
-- Type-2 history of user attributes we segment on (home area, tier, corporate account).
-- Reads one daily full extract per run; the DAG passes snapshot_ds={{ '{{ ds }}' }}.
select user_id, full_name, home_area, tier, corporate_account, signup_date, updated_at
from {{ source('silver', 'users') }}
where dt = '{{ var("snapshot_ds") }}'
{% endsnapshot %}
