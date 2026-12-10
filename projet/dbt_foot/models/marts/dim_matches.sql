select distinct
    match_id,
    match_date
from {{ ref('stg_tracking') }}
