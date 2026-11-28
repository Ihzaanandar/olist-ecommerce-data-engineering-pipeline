
-- =====================================================
-- FIX DELIVERY PERFORMANCE VIEW
-- Include all delivered orders, including missing dates
-- =====================================================

CREATE OR REPLACE VIEW analytics.vw_delivery_performance AS

SELECT
    o.order_id,

    s.status_code,

    d_purchase.full_date AS purchase_date,

    d_carrier.full_date AS carrier_delivery_date,

    d_delivered.full_date AS actual_delivery_date,

    d_estimated.full_date AS estimated_delivery_date,

    (
        d_delivered.full_date - d_purchase.full_date
    ) AS days_to_deliver,

    (
        d_delivered.full_date - d_estimated.full_date
    ) AS days_vs_estimated,

    CASE
        WHEN d_delivered.full_date IS NULL
            THEN 'Missing actual date'

        WHEN d_estimated.full_date IS NULL
            THEN 'Unknown estimate'

        WHEN d_delivered.full_date < d_estimated.full_date
            THEN 'Early'

        WHEN d_delivered.full_date = d_estimated.full_date
            THEN 'On Time'

        ELSE 'Late'
    END AS delivery_performance

FROM dw.fact_orders o

JOIN dw.dim_order_status s
    ON o.status_key = s.status_key

JOIN dw.dim_date d_purchase
    ON o.order_purchase_date_key = d_purchase.date_key

LEFT JOIN dw.dim_date d_carrier
    ON o.order_delivered_carrier_date_key = d_carrier.date_key

LEFT JOIN dw.dim_date d_delivered
    ON o.order_delivered_customer_date_key = d_delivered.date_key

LEFT JOIN dw.dim_date d_estimated
    ON o.order_estimated_delivery_date_key = d_estimated.date_key

WHERE s.status_code = 'delivered';


COMMENT ON VIEW analytics.vw_delivery_performance IS
'Delivery performance for all delivered orders, including missing actual delivery dates';
