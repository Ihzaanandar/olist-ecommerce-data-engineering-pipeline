-- =====================================================
-- E-COMMERCE DATA WAREHOUSE
-- LOAD DIMENSION TABLES
-- Source: staging
-- Target: dw
-- =====================================================

BEGIN;


-- =====================================================
-- 1. DIM CUSTOMER
-- =====================================================

INSERT INTO dw.dim_customer (
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state
)
SELECT
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state
FROM staging.customers
WHERE customer_id IS NOT NULL

ON CONFLICT (customer_id)
DO UPDATE SET
    customer_unique_id = EXCLUDED.customer_unique_id,
    customer_zip_code_prefix = EXCLUDED.customer_zip_code_prefix,
    customer_city = EXCLUDED.customer_city,
    customer_state = EXCLUDED.customer_state;


-- =====================================================
-- 2. DIM PRODUCT
-- =====================================================

INSERT INTO dw.dim_product (
    product_id,
    product_category_name,
    product_category_name_english,
    product_name_length,
    product_description_length,
    product_photos_qty,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm
)
SELECT
    p.product_id,
    p.product_category_name,
    c.product_category_name_english,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm
FROM staging.products p
LEFT JOIN staging.category_translation c
    ON p.product_category_name = c.product_category_name
WHERE p.product_id IS NOT NULL

ON CONFLICT (product_id)
DO UPDATE SET
    product_category_name = EXCLUDED.product_category_name,
    product_category_name_english = EXCLUDED.product_category_name_english,
    product_name_length = EXCLUDED.product_name_length,
    product_description_length = EXCLUDED.product_description_length,
    product_photos_qty = EXCLUDED.product_photos_qty,
    product_weight_g = EXCLUDED.product_weight_g,
    product_length_cm = EXCLUDED.product_length_cm,
    product_height_cm = EXCLUDED.product_height_cm,
    product_width_cm = EXCLUDED.product_width_cm;


-- =====================================================
-- 3. DIM SELLER
-- =====================================================

INSERT INTO dw.dim_seller (
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state
)
SELECT
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state
FROM staging.sellers
WHERE seller_id IS NOT NULL

ON CONFLICT (seller_id)
DO UPDATE SET
    seller_zip_code_prefix = EXCLUDED.seller_zip_code_prefix,
    seller_city = EXCLUDED.seller_city,
    seller_state = EXCLUDED.seller_state;


-- =====================================================
-- 4. DIM ORDER STATUS
-- =====================================================

INSERT INTO dw.dim_order_status (
    status_code,
    status_description
)
SELECT DISTINCT
    LOWER(TRIM(order_status)),
    CASE LOWER(TRIM(order_status))
        WHEN 'approved' THEN 'Order approved'
        WHEN 'canceled' THEN 'Order canceled'
        WHEN 'created' THEN 'Order created'
        WHEN 'delivered' THEN 'Order delivered'
        WHEN 'invoiced' THEN 'Order invoiced'
        WHEN 'processing' THEN 'Order processing'
        WHEN 'shipped' THEN 'Order shipped'
        WHEN 'unavailable' THEN 'Order unavailable'
        ELSE INITCAP(REPLACE(order_status, '_', ' '))
    END
FROM staging.orders
WHERE order_status IS NOT NULL

ON CONFLICT (status_code)
DO UPDATE SET
    status_description = EXCLUDED.status_description;


-- =====================================================
-- 5. DIM PAYMENT METHOD
-- =====================================================

INSERT INTO dw.dim_payment_method (
    payment_type,
    payment_method_description
)
SELECT DISTINCT
    LOWER(TRIM(payment_type)),
    CASE LOWER(TRIM(payment_type))
        WHEN 'credit_card' THEN 'Credit Card'
        WHEN 'debit_card' THEN 'Debit Card'
        WHEN 'boleto' THEN 'Boleto'
        WHEN 'voucher' THEN 'Voucher'
        WHEN 'not_defined' THEN 'Not Defined'
        ELSE INITCAP(REPLACE(payment_type, '_', ' '))
    END
FROM staging.order_payments
WHERE payment_type IS NOT NULL

ON CONFLICT (payment_type)
DO UPDATE SET
    payment_method_description =
        EXCLUDED.payment_method_description;


-- =====================================================
-- 6. DIM DATE
-- Generate calendar based on all relevant source dates
-- =====================================================

WITH date_values AS (

    SELECT order_purchase_timestamp::date AS full_date
    FROM staging.orders

    UNION ALL

    SELECT order_approved_at::date
    FROM staging.orders

    UNION ALL

    SELECT order_delivered_carrier_date::date
    FROM staging.orders

    UNION ALL

    SELECT order_delivered_customer_date::date
    FROM staging.orders

    UNION ALL

    SELECT order_estimated_delivery_date::date
    FROM staging.orders

    UNION ALL

    SELECT shipping_limit_date::date
    FROM staging.order_items

    UNION ALL

    SELECT review_creation_date::date
    FROM staging.order_reviews

    UNION ALL

    SELECT review_answer_timestamp::date
    FROM staging.order_reviews

),

date_bounds AS (
    SELECT
        MIN(full_date) AS start_date,
        MAX(full_date) AS end_date
    FROM date_values
    WHERE full_date IS NOT NULL
),

calendar AS (
    SELECT
        generate_series(
            start_date,
            end_date,
            INTERVAL '1 day'
        )::date AS full_date
    FROM date_bounds
    WHERE start_date IS NOT NULL
      AND end_date IS NOT NULL
)

INSERT INTO dw.dim_date (
    date_key,
    full_date,
    day_of_month,
    day_of_week,
    day_name,
    week_of_year,
    month_number,
    month_name,
    quarter,
    year,
    is_weekend
)
SELECT
    TO_CHAR(full_date, 'YYYYMMDD')::INTEGER,
    full_date,
    EXTRACT(DAY FROM full_date)::SMALLINT,
    EXTRACT(ISODOW FROM full_date)::SMALLINT,
    TRIM(TO_CHAR(full_date, 'FMDay')),
    EXTRACT(WEEK FROM full_date)::SMALLINT,
    EXTRACT(MONTH FROM full_date)::SMALLINT,
    TRIM(TO_CHAR(full_date, 'FMMonth')),
    EXTRACT(QUARTER FROM full_date)::SMALLINT,
    EXTRACT(YEAR FROM full_date)::SMALLINT,
    EXTRACT(ISODOW FROM full_date) IN (6, 7)
FROM calendar

ON CONFLICT (full_date)
DO UPDATE SET
    day_of_month = EXCLUDED.day_of_month,
    day_of_week = EXCLUDED.day_of_week,
    day_name = EXCLUDED.day_name,
    week_of_year = EXCLUDED.week_of_year,
    month_number = EXCLUDED.month_number,
    month_name = EXCLUDED.month_name,
    quarter = EXCLUDED.quarter,
    year = EXCLUDED.year,
    is_weekend = EXCLUDED.is_weekend;


COMMIT;