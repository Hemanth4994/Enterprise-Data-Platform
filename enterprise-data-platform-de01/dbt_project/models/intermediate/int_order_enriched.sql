WITH order_totals AS (
    SELECT
        order_id,
        COUNT(*) AS item_count,
        SUM(item_price) AS merchandise_revenue,
        SUM(freight_value) AS freight_revenue,
        SUM(gross_line_total) AS gross_order_value
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.customer_id,
    c.customer_city,
    c.customer_state,
    o.order_status,
    o.order_date,
    o.purchased_at,
    o.delivered_at,
    o.estimated_delivery_at,
    COALESCE(t.item_count, 0) AS item_count,
    COALESCE(t.merchandise_revenue, 0) AS merchandise_revenue,
    COALESCE(t.freight_revenue, 0) AS freight_revenue,
    COALESCE(t.gross_order_value, 0) AS gross_order_value,
    CASE
        WHEN o.delivered_at IS NOT NULL AND o.delivered_at <= o.estimated_delivery_at THEN TRUE
        ELSE FALSE
    END AS is_on_time_delivery
FROM {{ ref('stg_orders') }} o
LEFT JOIN order_totals t ON o.order_id = t.order_id
LEFT JOIN {{ ref('stg_customers') }} c ON o.customer_id = c.customer_id
