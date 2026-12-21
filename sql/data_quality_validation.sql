
-- Azure Databricks E-commerce Pipeline
-- Data Quality and Gold Layer Validation

USE ecommerce_dw;

-- 1. Layer row counts
SELECT 'Bronze Sales' AS table_name, COUNT(*) AS total_rows
FROM bronze_sales
UNION ALL
SELECT 'Silver Sales', COUNT(*)
FROM silver_sales
UNION ALL
SELECT 'Gold Customer Sales', COUNT(*)
FROM gold_customer_sales
UNION ALL
SELECT 'Gold City Sales', COUNT(*)
FROM gold_city_sales
UNION ALL
SELECT 'Gold Product Sales', COUNT(*)
FROM gold_product_sales;


-- 2. Gold customer sales validation
SELECT
    SUM(total_sales) AS total_sales,
    SUM(total_orders) AS total_orders
FROM gold_customer_sales;


-- 3. Gold city sales validation
SELECT
    city,
    total_sales,
    total_sales_records
FROM gold_city_sales
ORDER BY city;


-- 4. Gold product sales validation
SELECT
    product_id,
    total_sales,
    total_quantity,
    total_sales_records
FROM gold_product_sales
ORDER BY product_id;


-- 5. Data Quality audit history
SELECT
    run_time,
    COUNT(*) AS total_checks,
    SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed_checks,
    SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed_checks
FROM data_quality_audit
WHERE pipeline_name = 'ecommerce_medallion_pipeline'
GROUP BY run_time
ORDER BY run_time DESC;
