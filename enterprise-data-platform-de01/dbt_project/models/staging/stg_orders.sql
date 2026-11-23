SELECT
    order_id,
    customer_id,
    LOWER(TRIM(order_status)) AS order_status,
    CAST(order_purchase_timestamp AS TIMESTAMP) AS purchased_at,
    CAST(order_delivered_customer_date AS TIMESTAMP) AS delivered_at,
    CAST(order_estimated_delivery_date AS TIMESTAMP) AS estimated_delivery_at,
    DATE(order_purchase_timestamp) AS order_date
FROM {{ source('raw', 'raw_orders_csv') }}
WHERE order_id IS NOT NULL
