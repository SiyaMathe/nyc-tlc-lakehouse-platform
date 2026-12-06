select rate_code_key, rate_code_name from {{ ref('rate_codes') }}
