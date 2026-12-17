-- Egypt's work week is Sunday-Thursday, so weekly marts must bucket from Sunday (DuckDB dayofweek: Sunday = 0).
select 'mart_revenue_by_segment' as model, week as week_start
from {{ ref('mart_revenue_by_segment') }} where dayofweek(week) <> 0
union all
select 'mart_user_weekly_retention', cohort_week
from {{ ref('mart_user_weekly_retention') }} where dayofweek(cohort_week) <> 0
