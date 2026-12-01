{% test unique_combination_of_columns(model, combination_of_columns) %}
select {{ combination_of_columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1
{% endtest %}

{#
  SCD Type 2 integrity for a dbt snapshot:
    * exactly one open (current) version per key at most
    * versions of the same key never overlap and valid_from < valid_to
#}
{% test scd2_integrity(model, unique_key) %}
with versions as (
    select
        {{ unique_key }} as k,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) over (partition by {{ unique_key }} order by dbt_valid_from) as next_from
    from {{ model }}
),
too_many_current as (
    select k, 'more than one current version' as problem
    from versions where dbt_valid_to is null
    group by k having count(*) > 1
),
bad_ranges as (
    select k, 'valid_to <= valid_from or overlap with next version' as problem
    from versions
    where (dbt_valid_to is not null and dbt_valid_to <= dbt_valid_from)
       or (next_from is not null and (dbt_valid_to is null or dbt_valid_to > next_from))
)
select * from too_many_current
union all
select * from bad_ranges
{% endtest %}
