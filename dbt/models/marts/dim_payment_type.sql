select payment_type_key, payment_type_name from {{ ref('payment_types') }}
