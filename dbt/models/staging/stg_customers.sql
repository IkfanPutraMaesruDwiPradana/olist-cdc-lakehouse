{{ latest_state(source('bronze', 'customers'), ['customer_id'],
   ['customer_id', 'customer_unique_id', 'customer_zip_code_prefix', 'customer_city', 'customer_state']) }}
