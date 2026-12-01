-- Change-event volume per source table, operation and ingest batch (observability).
{% set tables = ['customers', 'sellers', 'products', 'orders', 'order_items', 'order_payments'] %}
with events as (
    {% for t in tables %}
    select '{{ t }}' as source_table, _op, _batch_id, _ingested_at from {{ source('bronze', t) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)
select
    source_table,
    case _op when 'r' then 'snapshot' when 'c' then 'insert' when 'u' then 'update' when 'd' then 'delete' end as operation,
    _batch_id                     as batch_id,
    min(_ingested_at)             as ingested_at,
    cast(count(*) as bigint)      as event_count
from events
group by 1, 2, 3
