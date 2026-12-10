select
    cast(player_id as integer) as player_id,
    cast(jersey_num as integer) as jersey_num,
    trim(player_name) as player_name,
    team_id,
    team_name,
    role
from {{ source('silver', 'players') }}
