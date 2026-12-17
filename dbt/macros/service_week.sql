{# Start of the Egyptian work week (Sunday) containing `col`.
   date_trunc('week') is ISO/Monday-based, which would put each Sunday in the
   previous week's bucket and split every Sun-Thu work week in two. #}
{% macro service_week(col) -%}
    cast(date_trunc('week', {{ col }} + interval 1 day) - interval 1 day as date)
{%- endmacro %}
