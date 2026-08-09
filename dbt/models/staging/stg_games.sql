with source as (

    select * from {{ source('raw', 'games') }}

)

select
    game_id,
    'https://lichess.org/' || game_id as game_url,

    white_player_id,
    black_player_id,

    result,
    {{ result_to_score('result') }} as white_score,

    white_elo,
    black_elo,
    white_rating_diff,
    black_rating_diff,

    played_at,
    opening_id,
    tournament_id,
    tournament_id is not null as is_tournament,

    -- `600+8` -> 600 and 8. Correspondence carries `-` and has neither.
    time_control,
    case when time_control = '-' then null
         else cast(split_part(time_control, '+', 1) as integer) end as initial_seconds,
    case when time_control = '-' then null
         else cast(split_part(time_control, '+', 2) as integer) end as increment_seconds,

    -- Lichess renamed the short half of Classical to Standard on 2017-11-01, so the
    -- raw column is not comparable across the year. Conform it and keep the original.
    speed_category as speed_category_raw,
    case when speed_category = 'Standard' then 'Classical'
         else speed_category end as speed_category,

    termination,
    ply_count

from source
