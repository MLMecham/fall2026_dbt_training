{#
  The PGN result string as a number, from white's point of view.
  `*` is an aborted game: no winner, and not a draw either, so it scores NULL.
#}

{% macro result_to_score(result_column) %}
  case {{ result_column }}
    when '1-0'     then 1.0
    when '0-1'     then 0.0
    when '1/2-1/2' then 0.5
    else null
  end
{% endmacro %}
