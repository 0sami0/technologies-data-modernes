{{ config(
    materialized = 'incremental',
    unique_key = 'tracking_key',
    incremental_strategy = 'delete+insert'
) }}
select
    tracking_key,
    match_id,
    match_date,
    second_ts,
    player_id,
    team_id,
    x,
    y,
    speed_kmh,
    step_distance_m,
    is_sprint
from {{ ref('stg_tracking') }}
{% if is_incremental() %}
where match_id not in (select distinct match_id from {{ this }})
   or second_ts >= (select max(second_ts) from {{ this }}) - 60
{% endif %}
