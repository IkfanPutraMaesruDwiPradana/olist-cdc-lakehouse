{#
  Collapse an append-only CDC changelog (bronze) into the current state of the source table.
  The newest event per primary key wins (Kafka offset order == commit order per key, because
  Debezium keys messages by primary key). Keys whose newest event is a delete are dropped.
#}
{% macro latest_state(source_relation, primary_key, columns) %}
with ranked as (
    select
        {{ columns | join(',\n        ') }},
        _op,
        _deleted,
        _source_ts_ms,
        _kafka_offset,
        row_number() over (
            partition by {{ primary_key | join(', ') }}
            order by _kafka_partition desc, _kafka_offset desc
        ) as _rn
    from {{ source_relation }}
)
select
    {{ columns | join(',\n    ') }},
    _op as cdc_last_op,
    from_unixtime(_source_ts_ms / 1000e0) as cdc_last_change_at,
    _kafka_offset as cdc_last_offset
from ranked
where _rn = 1
  and not _deleted
{% endmacro %}
