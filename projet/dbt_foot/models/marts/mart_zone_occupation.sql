select
    match_id,
    team_id,
    player_id,
    least(5, greatest(0, cast(floor(x / 17.5) as integer))) as zone_x,
    least(3, greatest(0, cast(floor(y / 17.0) as integer))) as zone_y,
    count(*) as seconds_in_zone
from {{ ref('fct_tracking') }}
group by 1, 2, 3, 4, 5
