-- OLTP Source Schema (Olist-aligned e-commerce tables with Debezium CDC readiness)
CREATE SCHEMA IF NOT EXISTS oltp;

CREATE TABLE IF NOT EXISTS oltp.customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    customer_unique_id VARCHAR(64) NOT NULL,
    customer_city VARCHAR(100) NOT NULL,
    customer_state CHAR(2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS oltp.orders (
    order_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL REFERENCES oltp.customers(customer_id),
    order_status VARCHAR(32) NOT NULL,
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS oltp.order_items (
    order_id VARCHAR(64) NOT NULL REFERENCES oltp.orders(order_id),
    order_item_id INT NOT NULL,
    product_id VARCHAR(64) NOT NULL,
    seller_id VARCHAR(64) NOT NULL,
    price NUMERIC(12, 2) NOT NULL CHECK (price >= 0),
    freight_value NUMERIC(12, 2) NOT NULL CHECK (freight_value >= 0),
    PRIMARY KEY (order_id, order_item_id)
);

-- Enable full replica identity for Debezium UPDATE/DELETE before-state capture
ALTER TABLE oltp.customers REPLICA IDENTITY FULL;
ALTER TABLE oltp.orders REPLICA IDENTITY FULL;
ALTER TABLE oltp.order_items REPLICA IDENTITY FULL;

INSERT INTO oltp.customers (customer_id, customer_unique_id, customer_city, customer_state)
VALUES
    ('cust_001', 'uniq_001', 'Sao Paulo', 'SP'),
    ('cust_002', 'uniq_002', 'Rio de Janeiro', 'RJ'),
    ('cust_003', 'uniq_003', 'Belo Horizonte', 'MG')
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO oltp.orders (order_id, customer_id, order_status, order_purchase_timestamp, order_delivered_customer_date, order_estimated_delivery_date)
VALUES
    ('ord_1001', 'cust_001', 'delivered', '2026-10-01 09:15:00', '2026-10-05 14:30:00', '2026-10-07 00:00:00'),
    ('ord_1002', 'cust_002', 'shipped',   '2026-10-02 11:45:00', NULL,                  '2026-10-09 00:00:00'),
    ('ord_1003', 'cust_003', 'delivered', '2026-10-03 16:20:00', '2026-10-06 10:00:00', '2026-10-08 00:00:00')
ON CONFLICT (order_id) DO NOTHING;

INSERT INTO oltp.order_items (order_id, order_item_id, product_id, seller_id, price, freight_value)
VALUES
    ('ord_1001', 1, 'prod_a1', 'sell_01', 149.90, 18.50),
    ('ord_1002', 1, 'prod_b2', 'sell_02', 89.50,  12.00),
    ('ord_1003', 1, 'prod_c3', 'sell_01', 299.00, 24.75)
ON CONFLICT (order_id, order_item_id) DO NOTHING;
