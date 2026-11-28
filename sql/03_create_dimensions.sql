
-- =====================================================
-- E-COMMERCE DATA WAREHOUSE
-- DIMENSION TABLES
-- =====================================================

-- 1. CUSTOMER DIMENSION
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL UNIQUE,
    customer_unique_id VARCHAR(50),
    customer_zip_code_prefix VARCHAR(10),
    customer_city TEXT,
    customer_state VARCHAR(2)
);


-- 2. PRODUCT DIMENSION
CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id VARCHAR(50) NOT NULL UNIQUE,
    product_category_name TEXT,
    product_category_name_english TEXT,
    product_name_length INTEGER,
    product_description_length INTEGER,
    product_photos_qty INTEGER,
    product_weight_g INTEGER,
    product_length_cm INTEGER,
    product_height_cm INTEGER,
    product_width_cm INTEGER
);


-- 3. SELLER DIMENSION
CREATE TABLE IF NOT EXISTS dw.dim_seller (
    seller_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seller_id VARCHAR(50) NOT NULL UNIQUE,
    seller_zip_code_prefix VARCHAR(10),
    seller_city TEXT,
    seller_state VARCHAR(2)
);


-- 4. DATE DIMENSION
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    day_of_month SMALLINT,
    day_of_week SMALLINT,
    day_name VARCHAR(10),
    week_of_year SMALLINT,
    month_number SMALLINT,
    month_name VARCHAR(12),
    quarter SMALLINT,
    year SMALLINT,
    is_weekend BOOLEAN
);


-- 5. ORDER STATUS DIMENSION
CREATE TABLE IF NOT EXISTS dw.dim_order_status (
    status_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status_code VARCHAR(30) NOT NULL UNIQUE,
    status_description TEXT
);


-- 6. PAYMENT METHOD DIMENSION
CREATE TABLE IF NOT EXISTS dw.dim_payment_method (
    payment_method_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_type VARCHAR(30) NOT NULL UNIQUE,
    payment_method_description TEXT
);


-- =====================================================
-- INDEXES
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_dim_customer_unique_id
ON dw.dim_customer(customer_unique_id);

CREATE INDEX IF NOT EXISTS idx_dim_customer_state
ON dw.dim_customer(customer_state);

CREATE INDEX IF NOT EXISTS idx_dim_product_category
ON dw.dim_product(product_category_name);

CREATE INDEX IF NOT EXISTS idx_dim_seller_state
ON dw.dim_seller(seller_state);


-- =====================================================
-- TABLE COMMENTS
-- =====================================================

COMMENT ON TABLE dw.dim_customer IS
'Customer dimension containing Olist customer information';

COMMENT ON TABLE dw.dim_product IS
'Product dimension containing product attributes and category';

COMMENT ON TABLE dw.dim_seller IS
'Seller dimension containing seller information';

COMMENT ON TABLE dw.dim_date IS
'Calendar dimension for time-based analysis';

COMMENT ON TABLE dw.dim_order_status IS
'Order status lookup dimension';

COMMENT ON TABLE dw.dim_payment_method IS
'Payment method lookup dimension';
