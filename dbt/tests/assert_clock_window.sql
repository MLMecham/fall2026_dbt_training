-- clock_seconds is NULL exactly when the game started before Lichess switched
-- [%clk] on, or the game is correspondence. Returns zero rows; fails on either a
-- stray early clock or an unexpected later NULL.
--
-- Rounding the boundary to 2017-04-01, or dropping the correspondence clause,
-- fails by millions of rows.

select
    m.game_id,
    m.ply_number,
    m.clock_seconds,
    g.played_at,
    g.speed_category

from {{ ref('stg_moves') }} m
join {{ ref('stg_games') }} g on m.game_id = g.game_id

where (m.clock_seconds is null)
   <> (g.played_at < cast('{{ var("clocks_start") }}' as timestamp)
       or g.speed_category = 'Correspondence')
