-- Source OLTP schema for the Olist Brazilian E-Commerce dataset.
-- Column names follow the original Kaggle CSVs (including the "lenght" typo).
CREATE SCHEMA IF NOT EXISTS olist;

CREATE TABLE olist.customers (
    customer_id              TEXT PRIMARY KEY,
    customer_unique_id       TEXT NOT NULL,
    customer_zip_code_prefix TEXT NOT NULL,
    customer_city            TEXT NOT NULL,
    customer_state           TEXT NOT NULL
);

CREATE TABLE olist.sellers (
    seller_id              TEXT PRIMARY KEY,
    seller_zip_code_prefix TEXT NOT NULL,
    seller_city            TEXT NOT NULL,
    seller_state           TEXT NOT NULL
);

CREATE TABLE olist.products (
    product_id                 TEXT PRIMARY KEY,
    product_category_name      TEXT,
    product_name_lenght        INTEGER,
    product_description_lenght INTEGER,
    product_photos_qty         INTEGER,
    product_weight_g           INTEGER,
    product_length_cm          INTEGER,
    product_height_cm          INTEGER,
    product_width_cm           INTEGER
);

CREATE TABLE olist.orders (
    order_id                      TEXT PRIMARY KEY,
    customer_id                   TEXT NOT NULL,
    order_status                  TEXT NOT NULL,
    order_purchase_timestamp      TIMESTAMP NOT NULL,
    order_approved_at             TIMESTAMP,
    order_delivered_carrier_date  TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP NOT NULL
);

CREATE TABLE olist.order_items (
    order_id            TEXT NOT NULL,
    order_item_id       INTEGER NOT NULL,
    product_id          TEXT NOT NULL,
    seller_id           TEXT NOT NULL,
    shipping_limit_date TIMESTAMP NOT NULL,
    price               NUMERIC(10, 2) NOT NULL,
    freight_value       NUMERIC(10, 2) NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE olist.order_payments (
    order_id             TEXT NOT NULL,
    payment_sequential   INTEGER NOT NULL,
    payment_type         TEXT NOT NULL,
    payment_installments INTEGER NOT NULL,
    payment_value        NUMERIC(10, 2) NOT NULL,
    PRIMARY KEY (order_id, payment_sequential)
);

-- Full before-images on UPDATE/DELETE so Debezium delete events carry every column.
ALTER TABLE olist.customers      REPLICA IDENTITY FULL;
ALTER TABLE olist.sellers        REPLICA IDENTITY FULL;
ALTER TABLE olist.products       REPLICA IDENTITY FULL;
ALTER TABLE olist.orders         REPLICA IDENTITY FULL;
ALTER TABLE olist.order_items    REPLICA IDENTITY FULL;
ALTER TABLE olist.order_payments REPLICA IDENTITY FULL;

-- Audit log of the synthetic change simulation (not captured by CDC).
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE ops.simulation_runs (
    run_id      SERIAL PRIMARY KEY,
    seed        INTEGER NOT NULL,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    manifest    JSONB NOT NULL
);
