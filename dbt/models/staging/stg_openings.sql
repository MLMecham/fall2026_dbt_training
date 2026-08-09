with source as (

    select * from {{ source('raw', 'openings') }}

)

select
    opening_id,
    eco_code,
    opening_name,

    -- The family is the text before the colon. Lichess also puts variation numbers
    -- outside the colon (`Philidor Defense #3`), so strip those too.
    trim(regexp_replace(split_part(opening_name, ':', 1), '\s*#\d+$', '')) as opening_family,

    -- ECO letter is the broadest grouping: A flank, B semi-open, C open, D closed, E indian
    left(eco_code, 1) as eco_volume

from source
