select * from {{ ref('fct_tracking') }}
where speed_kmh < 0 or speed_kmh > 40
