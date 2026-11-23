{{
    config(
        materialized='incremental',
        unique_key='order_date'
    )
}}

SELECT
    order_date,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(CASE WHEN order_status = 'delivered' THEN 1 ELSE 0 END) AS delivered_orders,
    SUM(merchandise_revenue) AS merchandise_revenue,
    SUM(freight_revenue) AS freight_revenue,
    SUM(gross_order_value) AS gross_revenue,
    AVG(CASE WHEN delivered_at IS NOT NULL THEN CASE WHEN is_on_time_delivery THEN 1.0 ELSE 0.0 END END) AS on_time_delivery_rate
FROM {{ ref('int_order_enriched') }}
{% if is_incremental() %}
WHERE order_date >= (SELECT COALESCE(MAX(order_date), DATE '1900-01-01') FROM {{ this }})
{% endif %}
GROUP BY order_date
