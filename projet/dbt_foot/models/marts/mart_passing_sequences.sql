with ordered_passes as (
    select
        match_id,
        second_ts,
        team_id,
        player_id,
        outcome,
        lag(team_id) over (partition by match_id order by second_ts) as prev_team,
        lag(player_id) over (partition by match_id order by second_ts) as prev_player
    from {{ ref('fct_events') }}
    where event_type = 'pass' and outcome = 'success'
)
select
    match_id,
    team_id,
    prev_player as from_player_id,
    player_id as to_player_id,
    count(*) as nb_passes_enchaines
from ordered_passes
where team_id = prev_team and prev_player <> player_id
group by 1, 2, 3, 4
