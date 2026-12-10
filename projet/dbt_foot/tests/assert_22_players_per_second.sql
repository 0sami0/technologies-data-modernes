select match_id, second_ts, count(distinct player_id) as nb_players
from {{ ref('fct_tracking') }}
group by 1, 2
having count(distinct player_id) <> 22
