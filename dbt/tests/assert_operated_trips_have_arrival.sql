select trip_id from {{ ref('fct_trips') }}
where trip_status = 'operated' and actual_arrival is null
