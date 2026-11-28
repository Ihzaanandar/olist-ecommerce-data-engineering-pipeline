
-- =====================================================
-- E-COMMERCE DATA WAREHOUSE
-- FACT TABLES
-- PostgreSQL 16
-- =====================================================

-- =====================================================
-- 1. FACT ORDERS
-- Grain: one row per order_id
-- =====================================================

CREATE TABLE IF NOT EXISTS dw.fact_orders (
    order_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    order_id VARCHAR(50) NOT NULL UNIQUE,

    customer_key BIGINT NOT NULL
        REFERENCES dw.dim_customer(customer_key),

    status_key SMALLINT NOT NULL
        REFERENCES dw.dim_order_status(status_key),

    order_purchase_date_key INTEGER NOT NULL
        REFERENCES dw.dim_date(date_key),

    order_approved_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    order_delivered_carrier_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    order_delivered_customer_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    order_estimated_delivery_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    order_count SMALLINT NOT NULL DEFAULT 1
        CHECK (order_count = 1)
);


-- =====================================================
-- 2. FACT ORDER ITEMS
-- Grain: one row per order_id + order_item_id
-- =====================================================

CREATE TABLE IF NOT EXISTS dw.fact_order_items (
    order_item_fact_key BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    order_id VARCHAR(50) NOT NULL,
    order_item_id INTEGER NOT NULL,

    customer_key BIGINT NOT NULL
        REFERENCES dw.dim_customer(customer_key),

    product_key BIGINT NOT NULL
        REFERENCES dw.dim_product(product_key),

    seller_key BIGINT NOT NULL
        REFERENCES dw.dim_seller(seller_key),

    status_key SMALLINT NOT NULL
        REFERENCES dw.dim_order_status(status_key),

    purchase_date_key INTEGER NOT NULL
        REFERENCES dw.dim_date(date_key),

    shipping_limit_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    price NUMERIC(12,2) NOT NULL,

    freight_value NUMERIC(12,2) NOT NULL,

    item_total_value NUMERIC(12,2) NOT NULL,

    item_count SMALLINT NOT NULL DEFAULT 1
        CHECK (item_count = 1),

    CONSTRAINT uq_fact_order_items
        UNIQUE (order_id, order_item_id)
);


-- =====================================================
-- 3. FACT PAYMENTS
-- Grain: one row per order_id + payment_sequential
-- =====================================================

CREATE TABLE IF NOT EXISTS dw.fact_payments (
    payment_fact_key BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    order_id VARCHAR(50) NOT NULL,
    payment_sequential INTEGER NOT NULL,

    customer_key BIGINT NOT NULL
        REFERENCES dw.dim_customer(customer_key),

    status_key SMALLINT NOT NULL
        REFERENCES dw.dim_order_status(status_key),

    payment_method_key SMALLINT NOT NULL
        REFERENCES dw.dim_payment_method(payment_method_key),

    purchase_date_key INTEGER NOT NULL
        REFERENCES dw.dim_date(date_key),

    payment_installments INTEGER,

    payment_value NUMERIC(12,2) NOT NULL,

    payment_count SMALLINT NOT NULL DEFAULT 1
        CHECK (payment_count = 1),

    CONSTRAINT uq_fact_payments
        UNIQUE (order_id, payment_sequential)
);


-- =====================================================
-- 4. FACT REVIEWS
-- Grain: one row per review_id + order_id
-- =====================================================

CREATE TABLE IF NOT EXISTS dw.fact_reviews (
    review_fact_key BIGINT
        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    review_id VARCHAR(50) NOT NULL,
    order_id VARCHAR(50) NOT NULL,

    customer_key BIGINT NOT NULL
        REFERENCES dw.dim_customer(customer_key),

    review_creation_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    review_answer_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    review_score INTEGER,

    review_comment_title TEXT,
    review_comment_message TEXT,

    review_count SMALLINT NOT NULL DEFAULT 1
        CHECK (review_count = 1),

    scored_review_count SMALLINT NOT NULL DEFAULT 0
        CHECK (scored_review_count IN (0, 1)),

    CONSTRAINT uq_fact_reviews
        UNIQUE (review_id, order_id)
);


-- =====================================================
-- INDEXES FOR ANALYTICAL QUERIES
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_fact_orders_customer
ON dw.fact_orders(customer_key);

CREATE INDEX IF NOT EXISTS idx_fact_orders_purchase_date
ON dw.fact_orders(order_purchase_date_key);

CREATE INDEX IF NOT EXISTS idx_fact_orders_status
ON dw.fact_orders(status_key);


CREATE INDEX IF NOT EXISTS idx_fact_items_product
ON dw.fact_order_items(product_key);

CREATE INDEX IF NOT EXISTS idx_fact_items_seller
ON dw.fact_order_items(seller_key);

CREATE INDEX IF NOT EXISTS idx_fact_items_purchase_date
ON dw.fact_order_items(purchase_date_key);


CREATE INDEX IF NOT EXISTS idx_fact_payments_method
ON dw.fact_payments(payment_method_key);

CREATE INDEX IF NOT EXISTS idx_fact_payments_purchase_date
ON dw.fact_payments(purchase_date_key);


CREATE INDEX IF NOT EXISTS idx_fact_reviews_customer
ON dw.fact_reviews(customer_key);

CREATE INDEX IF NOT EXISTS idx_fact_reviews_score
ON dw.fact_reviews(review_score);

CREATE INDEX IF NOT EXISTS idx_fact_reviews_creation_date
ON dw.fact_reviews(review_creation_date_key);


-- =====================================================
-- TABLE COMMENTS
-- =====================================================

COMMENT ON TABLE dw.fact_orders IS
'Order-level fact table with one record per order';

COMMENT ON TABLE dw.fact_order_items IS
'Order item fact table with one record per order item';

COMMENT ON TABLE dw.fact_payments IS
'Payment fact table with one record per payment sequence';

COMMENT ON TABLE dw.fact_reviews IS
'Review fact table with one record per review and order combination';
