with source as (

    select * from {{ source('raw', 'players') }}

)

select
    player_id,
    username,
    is_cohort,
    first_game_month,
    title,
    title is not null as is_titled
from source
