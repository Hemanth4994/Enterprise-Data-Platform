SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    CAST(price AS NUMERIC(12, 2)) AS item_price,
    CAST(freight_value AS NUMERIC(12, 2)) AS freight_value,
    CAST(price + freight_value AS NUMERIC(12, 2)) AS gross_line_total
FROM {{ source('raw', 'raw_order_items_csv') }}
WHERE price >= 0 AND freight_value >= 0
