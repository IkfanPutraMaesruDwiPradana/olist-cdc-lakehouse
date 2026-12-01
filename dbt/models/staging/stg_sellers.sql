{{ latest_state(source('bronze', 'sellers'), ['seller_id'],
   ['seller_id', 'seller_zip_code_prefix', 'seller_city', 'seller_state']) }}
