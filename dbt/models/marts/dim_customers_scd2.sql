-- Customer dimension with full location history (SCD Type 2) from snp_customers.
select
    dbt_scd_id                                   as customer_version_id,
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,
    cast(dbt_valid_from as timestamp(6))         as valid_from,
    cast(dbt_valid_to as timestamp(6))           as valid_to,
    dbt_valid_to is null                         as is_current,
    cast(row_number() over (partition by customer_id order by dbt_valid_from) as integer) as version_number
from {{ ref('snp_customers') }}
