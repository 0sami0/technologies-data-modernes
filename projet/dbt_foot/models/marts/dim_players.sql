select
    player_id,
    jersey_num,
    player_name,
    team_id,
    team_name,
    role
from {{ ref('stg_players') }}
