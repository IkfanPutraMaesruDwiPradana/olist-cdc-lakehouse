-- Events quarantined by the data contract must never appear in the silver layer.
select o.order_id
from {{ ref('stg_orders') }} o
join {{ source('bronze', 'dead_letter') }} d
  on d.source_table = 'orders'
 and json_extract_scalar(d.event_value, '$.order_id') = o.order_id
