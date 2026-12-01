{{ config(severity='warn') }}
-- Informational: orders whose payments differ from items+freight by more than 1 BRL.
select order_id, items_value + freight_value as billed, payment_value
from {{ ref('fct_orders') }}
where item_count > 0
  and abs(items_value + freight_value - payment_value) > 1
