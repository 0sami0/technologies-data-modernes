select
    event_id,
    match_id,
    cast(match_date as date) as match_date,
    cast(second_ts as integer) as second_ts,
    cast(player_id as integer) as player_id,
    team_id,
    team_name,
    event_type,
    outcome,
    cast(x as double) as x,
    cast(y as double) as y,
    cast(end_x as double) as end_x,
    cast(end_y as double) as end_y,
    cast(xg as double) as xg
from {{ source('silver', 'events') }}
