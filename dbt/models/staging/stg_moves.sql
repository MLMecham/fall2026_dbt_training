with source as (

    select * from {{ source('raw', 'moves') }}

)

select
    game_id,
    ply_number,
    move_number,
    color,
    san,

    piece_moved,
    piece_captured,
    promotion_piece,
    from_square,
    to_square,

    is_capture,
    is_check,
    is_checkmate,
    is_castle,
    castle_side,
    is_en_passant,

    clock_seconds,
    material_balance_after

from source
