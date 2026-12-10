select * from {{ ref('fct_tracking') }}
where x < 0 or x > 105 or y < 0 or y > 68
