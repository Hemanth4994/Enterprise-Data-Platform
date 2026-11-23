SELECT
    customer_id,
    customer_unique_id,
    TRIM(customer_city) AS customer_city,
    UPPER(TRIM(customer_state)) AS customer_state,
    cdc_op,
    cdc_ts_ms
FROM {{ source('raw', 'raw_customers_cdc') }}
WHERE cdc_op <> 'd'
