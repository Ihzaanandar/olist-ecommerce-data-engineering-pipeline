
-- =====================================================
-- E-COMMERCE DATA WAREHOUSE
-- STAGING TABLES
-- PostgreSQL 16
-- =====================================================

-- 1. CUSTOMERS
CREATE TABLE IF NOT EXISTS staging.customers (
    customer_id VARCHAR(50),
    customer_unique_id VARCHAR(50),
    customer_zip_code_prefix VARCHAR(10),
    customer_city TEXT,
    customer_state VARCHAR(2)
);

-- 2. GEOLOCATION
CREATE TABLE IF NOT EXISTS staging.geolocation (
    geolocation_zip_code_prefix VARCHAR(10),
    geolocation_lat DOUBLE PRECISION,
    geolocation_lng DOUBLE PRECISION,
    geolocation_city TEXT,
    geolocation_state VARCHAR(2)
);

-- 3. ORDERS
CREATE TABLE IF NOT EXISTS staging.orders (
    order_id VARCHAR(50),
    customer_id VARCHAR(50),
    order_status VARCHAR(30),
    order_purchase_timestamp TIMESTAMP,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP
);

-- 4. ORDER ITEMS
CREATE TABLE IF NOT EXISTS staging.order_items (
    order_id VARCHAR(50),
    order_item_id INTEGER,
    product_id VARCHAR(50),
    seller_id VARCHAR(50),
    shipping_limit_date TIMESTAMP,
    price NUMERIC(12,2),
    freight_value NUMERIC(12,2)
);

-- 5. ORDER PAYMENTS
CREATE TABLE IF NOT EXISTS staging.order_payments (
    order_id VARCHAR(50),
    payment_sequential INTEGER,
    payment_type VARCHAR(30),
    payment_installments INTEGER,
    payment_value NUMERIC(12,2)
);

-- 6. ORDER REVIEWS
CREATE TABLE IF NOT EXISTS staging.order_reviews (
    review_id VARCHAR(50),
    order_id VARCHAR(50),
    review_score INTEGER,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP
);

-- 7. PRODUCTS
CREATE TABLE IF NOT EXISTS staging.products (
    product_id VARCHAR(50),
    product_category_name TEXT,
    product_name_length INTEGER,
    product_description_length INTEGER,
    product_photos_qty INTEGER,
    product_weight_g INTEGER,
    product_length_cm INTEGER,
    product_height_cm INTEGER,
    product_width_cm INTEGER
);

-- 8. SELLERS
CREATE TABLE IF NOT EXISTS staging.sellers (
    seller_id VARCHAR(50),
    seller_zip_code_prefix VARCHAR(10),
    seller_city TEXT,
    seller_state VARCHAR(2)
);

-- 9. CATEGORY TRANSLATION
CREATE TABLE IF NOT EXISTS staging.category_translation (
    product_category_name TEXT,
    product_category_name_english TEXT
);


-- =====================================================
-- TABLE COMMENTS
-- =====================================================

COMMENT ON SCHEMA staging IS
'Cleaned source datasets before dimensional modeling';

COMMENT ON TABLE staging.customers IS
'Cleaned Olist customer records';

COMMENT ON TABLE staging.geolocation IS
'Olist geolocation records by postal code';

COMMENT ON TABLE staging.orders IS
'Olist order transaction records';

COMMENT ON TABLE staging.order_items IS
'Individual items associated with each order';

COMMENT ON TABLE staging.order_payments IS
'Payment records for each order';

COMMENT ON TABLE staging.order_reviews IS
'Customer reviews associated with orders';

COMMENT ON TABLE staging.products IS
'Product master data';

COMMENT ON TABLE staging.sellers IS
'Seller master data';

COMMENT ON TABLE staging.category_translation IS
'Portuguese to English product category mapping';
