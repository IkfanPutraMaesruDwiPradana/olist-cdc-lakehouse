-- One row per live order with item/payment totals and the customer's current location.
with items as (
    select
        order_id,
        count(*)                              as item_count,
        sum(price)                            as items_value,
        sum(freight_value)                    as freight_value
    from {{ ref('stg_order_items') }}
    group by order_id
),
payments as (
    select order_id, sum(payment_value) as payment_value
    from {{ ref('stg_order_payments') }}
    group by order_id
)
select
    o.order_id,
    o.customer_id,
    c.customer_state                                     as customer_state_current,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    cast(coalesce(i.item_count, 0) as integer)           as item_count,
    cast(coalesce(i.items_value, 0) as decimal(12, 2))   as items_value,
    cast(coalesce(i.freight_value, 0) as decimal(12, 2)) as freight_value,
    cast(coalesce(p.payment_value, 0) as decimal(12, 2)) as payment_value,
    o.order_delivered_customer_date > o.order_estimated_delivery_date as is_late,
    o.cdc_last_op,
    o.cdc_last_change_at
from {{ ref('stg_orders') }} o
left join {{ ref('stg_customers') }} c on c.customer_id = o.customer_id
left join items i on i.order_id = o.order_id
left join payments p on p.order_id = o.order_id
