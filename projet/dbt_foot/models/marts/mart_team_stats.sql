select
    match_id,
    team_id,
    team_name,
    round(sum(distance_km), 2) as total_distance_km,
    sum(nb_sprints) as total_sprints,
    max(max_speed_kmh) as max_speed_kmh,
    sum(nb_passes) as total_passes,
    sum(nb_passes_reussies) as total_passes_reussies,
    sum(nb_tirs) as total_tirs,
    sum(nb_buts) as total_buts,
    round(sum(total_xg), 3) as total_xg
from {{ ref('mart_player_stats') }}
group by 1, 2, 3
