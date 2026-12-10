select
    event_id,
    match_id,
    match_date,
    second_ts,
    player_id,
    team_id,
    event_type,
    outcome,
    x,
    y,
    end_x,
    end_y,
    xg
from {{ ref('stg_events') }}
