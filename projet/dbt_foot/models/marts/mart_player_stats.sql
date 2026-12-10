with track_agg as (
    select
        match_id,
        player_id,
        round(sum(step_distance_m) / 1000.0, 2) as distance_km,
        sum(case when is_sprint then 1 else 0 end) as nb_sprints,
        round(max(speed_kmh), 2) as max_speed_kmh,
        round(avg(speed_kmh), 2) as avg_speed_kmh,
        round(avg(x), 2) as avg_x,
        round(avg(y), 2) as avg_y
    from {{ ref('fct_tracking') }}
    group by 1, 2
),
ev_agg as (
    select
        match_id,
        player_id,
        count(*) filter (where event_type = 'pass') as nb_passes,
        count(*) filter (where event_type = 'pass' and outcome = 'success') as nb_passes_reussies,
        count(*) filter (where event_type = 'shot') as nb_tirs,
        count(*) filter (where event_type = 'shot' and outcome = 'goal') as nb_buts,
        count(*) filter (where event_type = 'tackle') as nb_tacles,
        count(*) filter (where event_type = 'interception') as nb_interceptions,
        round(coalesce(sum(xg), 0), 3) as total_xg
    from {{ ref('fct_events') }}
    group by 1, 2
)
select
    t.match_id,
    p.player_id,
    p.player_name,
    p.team_id,
    p.team_name,
    p.role,
    t.distance_km,
    t.nb_sprints,
    t.max_speed_kmh,
    t.avg_speed_kmh,
    t.avg_x,
    t.avg_y,
    coalesce(e.nb_passes, 0) as nb_passes,
    coalesce(e.nb_passes_reussies, 0) as nb_passes_reussies,
    coalesce(e.nb_tirs, 0) as nb_tirs,
    coalesce(e.nb_buts, 0) as nb_buts,
    coalesce(e.nb_tacles, 0) as nb_tacles,
    coalesce(e.nb_interceptions, 0) as nb_interceptions,
    coalesce(e.total_xg, 0.0) as total_xg
from track_agg t
join {{ ref('dim_players') }} p using (player_id)
left join ev_agg e using (match_id, player_id)
