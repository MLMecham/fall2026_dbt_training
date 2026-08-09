{#
  Stands the RAW schema up over the Parquet in data/out/.

      dbt run-operation create_raw_views

  On Snowflake this step is a stage plus COPY INTO and the tables are real. Here they
  are views over the files, so nothing is copied. Either way `sources.yml` sees
  raw.players / raw.openings / raw.games / raw.moves and the models don't know the
  difference.

  Paths are relative to the directory dbt runs in.
#}

{% macro create_raw_views() %}
  {% set out = var("out_dir") %}
  {% set tables = {
      "players":  out ~ "/players.parquet",
      "openings": out ~ "/openings.parquet",
      "games":    out ~ "/games/*.parquet",
      "moves":    out ~ "/moves/*.parquet"
  } %}

  {% do run_query("create schema if not exists raw") %}

  {% for name, path in tables.items() %}
    {% set sql %}
      create or replace view raw.{{ name }} as
      select * from read_parquet('{{ path }}')
    {% endset %}
    {% do run_query(sql) %}
    {% set n = run_query("select count(*) from raw." ~ name) %}
    {{ log("raw." ~ name ~ ": " ~ n.columns[0][0] ~ " rows <- " ~ path, info=True) }}
  {% endfor %}
{% endmacro %}
