-- Every observed version of each order (status transitions, milestone fills, hard deletes).
select
    dbt_scd_id                                   as order_version_id,
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp,
    order_delivered_customer_date,
    cast(dbt_valid_from as timestamp(6))         as valid_from,
    cast(dbt_valid_to as timestamp(6))           as valid_to,
    dbt_valid_to is null                         as is_current,
    cast(row_number() over (partition by order_id order by dbt_valid_from) as integer) as version_number
from {{ ref('snp_orders') }}
