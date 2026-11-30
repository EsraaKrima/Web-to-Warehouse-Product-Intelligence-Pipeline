
-- ==========================================
-- 1. GOLD TABLE ROW COUNTS
-- ==========================================

SELECT 'Dim_product' AS table_name, COUNT(*) AS row_count
FROM dbo.Dim_product

UNION ALL

SELECT 'Dim_date', COUNT(*)
FROM dbo.Dim_date

UNION ALL

SELECT 'Dim_seller', COUNT(*)
FROM dbo.Dim_seller

UNION ALL

SELECT 'fact_price', COUNT(*)
FROM dbo.fact_price;


-- ==========================================
-- 2. FACT DATE DISTRIBUTION
-- ==========================================

SELECT
    date_key,
    COUNT(*) AS records_count
FROM dbo.fact_price
GROUP BY date_key
ORDER BY date_key;


-- ==========================================
-- 3. REFERENTIAL INTEGRITY CHECKS
-- ==========================================

-- Check missing Date dimension references
SELECT
    F.date_key
FROM dbo.fact_price AS F
LEFT JOIN dbo.Dim_date AS D
    ON F.date_key = D.date_key
WHERE D.date_key IS NULL;


-- Check missing Product dimension references
SELECT
    F.product_key
FROM dbo.fact_price AS F
LEFT JOIN dbo.Dim_product AS D
    ON F.product_key = D.product_key
WHERE D.product_key IS NULL;


-- Check missing Seller dimension references
SELECT
    F.seller_key
FROM dbo.fact_price AS F
LEFT JOIN dbo.Dim_seller AS D
    ON F.seller_key = D.seller_key
WHERE D.seller_key IS NULL;


-- ==========================================
-- 4. NULL VALUE CHECKS
-- ==========================================

SELECT COUNT(*) AS null_price_count
FROM dbo.fact_price
WHERE price IS NULL;


SELECT
    SUM(CASE WHEN product_key IS NULL THEN 1 ELSE 0 END) AS null_product_keys,
    SUM(CASE WHEN date_key IS NULL THEN 1 ELSE 0 END) AS null_date_keys,
    SUM(CASE WHEN seller_key IS NULL THEN 1 ELSE 0 END) AS null_seller_keys
FROM dbo.fact_price;


-- ==========================================
-- 5. DUPLICATE KEY CHECKS
-- ==========================================

SELECT
    product_key,
    COUNT(*) AS duplicate_count
FROM dbo.Dim_product
GROUP BY product_key
HAVING COUNT(*) > 1;


SELECT
    date_key,
    COUNT(*) AS duplicate_count
FROM dbo.Dim_date
GROUP BY date_key
HAVING COUNT(*) > 1;


SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT seller_key) AS unique_keys,
    COUNT(DISTINCT seller_name) AS unique_sellers
FROM dbo.Dim_seller;


-- ==========================================
-- 6. FACT DATA QUALITY CHECKS
-- ==========================================

SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT fact_id) AS unique_fact_ids,
    COUNT(price) AS non_null_prices,
    COUNT(discount_pct) AS non_null_discounts,
    SUM(CASE WHEN price < 0 THEN 1 ELSE 0 END) AS negative_prices,
    SUM(CASE WHEN regular_price < 0 THEN 1 ELSE 0 END) AS negative_regular_prices,
    SUM(CASE WHEN rating < 0 OR rating > 5 THEN 1 ELSE 0 END) AS invalid_ratings,
    SUM(CASE WHEN review_count < 0 THEN 1 ELSE 0 END) AS negative_review_counts
FROM dbo.fact_price;
