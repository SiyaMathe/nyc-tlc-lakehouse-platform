{#-
  Partition selection for incremental models (partition-replace semantics).

  * --vars '{partitions: [...]}'  -> exactly those months (backfill / replay)
  * incremental run              -> months whose upstream batch_id is not yet in this model
  * full refresh / first run     -> everything

  Paired with incremental_strategy='delete+insert' and unique_key='pickup_year_month', each
  selected month is deleted and re-inserted as a whole: idempotent, and a backfill of one
  month never rescans or rewrites the others.
-#}
{% macro partitions_to_process(upstream, column='pickup_year_month') -%}
    {%- set requested = var('partitions', []) -%}
    {%- if requested -%}
        {{ column }} in ({% for p in requested %}'{{ p }}'{% if not loop.last %}, {% endif %}{% endfor %})
    {%- elif is_incremental() -%}
        {{ column }} in (
            select distinct u.{{ column }}
            from (select distinct {{ column }}, batch_id from {{ upstream }}) u
            where not exists (
                select 1 from (select distinct {{ column }}, batch_id from {{ this }}) t
                where t.{{ column }} = u.{{ column }} and t.batch_id = u.batch_id
            )
        )
    {%- else -%}
        true
    {%- endif -%}
{%- endmacro %}
