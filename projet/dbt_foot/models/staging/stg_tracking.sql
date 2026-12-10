select
    match_id || '_' || cast(player_id as varchar) || '_' || cast(second_ts as varchar) as tracking_key,
    match_id,
    cast(match_date as date) as match_date,
    cast(second_ts as integer) as second_ts,
    cast(player_id as integer) as player_id,
    team_id,
    team_name,
    role,
    cast(x as double) as x,
    cast(y as double) as y,
    cast(speed_kmh as double) as speed_kmh,
    cast(step_distance_m as double) as step_distance_m,
    cast(is_sprint as boolean) as is_sprint
from {{ source('silver', 'tracking') }}
