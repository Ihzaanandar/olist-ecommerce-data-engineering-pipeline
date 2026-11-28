
-- =====================================================
-- E-COMMERCE DATA WAREHOUSE
-- PostgreSQL Schema Initialization
-- =====================================================

-- 1. STAGING SCHEMA
CREATE SCHEMA IF NOT EXISTS staging;

COMMENT ON SCHEMA staging IS
'Temporary and intermediate tables for ETL processing';


-- 2. DATA WAREHOUSE SCHEMA
CREATE SCHEMA IF NOT EXISTS dw;

COMMENT ON SCHEMA dw IS
'Dimensional data warehouse containing facts and dimensions';


-- 3. ANALYTICS SCHEMA
CREATE SCHEMA IF NOT EXISTS analytics;

COMMENT ON SCHEMA analytics IS
'Analytical views and reporting layer for Power BI';
