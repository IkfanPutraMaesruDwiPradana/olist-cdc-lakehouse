{{ latest_state(source('bronze', 'order_payments'), ['order_id', 'payment_sequential'],
   ['order_id', 'payment_sequential', 'payment_type', 'payment_installments', 'payment_value']) }}
