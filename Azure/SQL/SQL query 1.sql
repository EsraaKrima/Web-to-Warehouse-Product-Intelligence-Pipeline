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





SELECT
    TABLE_SCHEMA,
    TABLE_NAME
FROM INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA = 'dbo'
  AND TABLE_NAME = 'silver_price';

SELECT COUNT(*) AS total_rows
FROM dbo.silver_price;










SELECT 'dim_product' AS table_name, COUNT(*) AS total_rows
FROM dbo.dim_product

UNION ALL

SELECT 'dim_seller', COUNT(*)
FROM dbo.dim_seller

UNION ALL

SELECT 'dim_date', COUNT(*)
FROM dbo.dim_date

UNION ALL

SELECT 'fact_price', COUNT(*)
FROM dbo.fact_price;




SELECT
    date_key,
    COUNT(*) AS records_count
FROM dbo.fact_price
GROUP BY date_key
ORDER BY date_key;



SELECT
    F.date_key
FROM dbo.fact_price F
LEFT JOIN dbo.Dim_date D
    ON F.date_key = D.date_key
WHERE D.date_key IS NULL;


SELECT
    F.date_key
FROM dbo.fact_price AS F
LEFT JOIN dbo.Dim_date AS D
    ON F.date_key = D.date_key
WHERE D.date_key IS NULL;



SELECT
    F.product_key
FROM dbo.fact_price AS F
LEFT JOIN dbo.Dim_product AS D
    ON F.product_key = D.product_key
WHERE D.product_key IS NULL;



SELECT
    F.seller_key
FROM dbo.fact_price AS F
LEFT JOIN dbo.Dim_seller AS D
    ON F.seller_key = D.seller_key
WHERE D.seller_key IS NULL;



SELECT COUNT(*) AS null_price_count
FROM dbo.fact_price
WHERE price IS NULL;



SELECT
    SUM(CASE WHEN product_key IS NULL THEN 1 ELSE 0 END) AS null_product_keys,
    SUM(CASE WHEN date_key IS NULL THEN 1 ELSE 0 END) AS null_date_keys,
    SUM(CASE WHEN seller_key IS NULL THEN 1 ELSE 0 END) AS null_seller_keys
FROM dbo.fact_price;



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











SELECT
    'dim_product' AS table_name,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT product_key) AS unique_keys,
    COUNT(product_key) AS non_null_keys
FROM dbo.dim_product

UNION ALL

SELECT
    'dim_seller',
    COUNT(*),
    COUNT(DISTINCT seller_key),
    COUNT(seller_key)
FROM dbo.dim_seller

UNION ALL

SELECT
    'dim_date',
    COUNT(*),
    COUNT(DISTINCT date_key),
    COUNT(date_key)
FROM dbo.dim_date;

























SELECT
    COUNT(*) AS total_rows,

    SUM(CASE WHEN f.product_key IS NULL THEN 1 ELSE 0 END)
        AS null_product_keys,

    SUM(CASE WHEN p.product_key IS NULL THEN 1 ELSE 0 END)
        AS unmatched_product_keys,

    SUM(CASE WHEN f.seller_key IS NULL THEN 1 ELSE 0 END)
        AS null_seller_keys,

    SUM(CASE WHEN s.seller_key IS NULL THEN 1 ELSE 0 END)
        AS unmatched_seller_keys,

    SUM(CASE WHEN f.date_key IS NULL THEN 1 ELSE 0 END)
        AS null_date_keys,

    SUM(CASE WHEN d.date_key IS NULL THEN 1 ELSE 0 END)
        AS unmatched_date_keys

FROM dbo.fact_price f

LEFT JOIN dbo.dim_product p
    ON f.product_key = p.product_key

LEFT JOIN dbo.dim_seller s
    ON f.seller_key = s.seller_key

LEFT JOIN dbo.dim_date d
    ON f.date_key = d.date_key;









    SELECT TOP 10 date_key
FROM dbo.dim_date
ORDER BY date_key;

SELECT TOP 10 date_key
FROM dbo.fact_price
ORDER BY date_key;



SELECT TOP 10 date_key
FROM dbo.fact_price
ORDER BY date_key;






SELECT
    COUNT(*) AS total_rows,

    SUM(CASE WHEN f.product_key IS NULL THEN 1 ELSE 0 END)
        AS null_product_keys,

    SUM(CASE WHEN p.product_key IS NULL THEN 1 ELSE 0 END)
        AS unmatched_product_keys,

    SUM(CASE WHEN f.seller_key IS NULL THEN 1 ELSE 0 END)
        AS null_seller_keys,

    SUM(CASE WHEN s.seller_key IS NULL THEN 1 ELSE 0 END)
        AS unmatched_seller_keys,

    SUM(CASE WHEN f.date_key IS NULL THEN 1 ELSE 0 END)
        AS null_date_keys,

    SUM(CASE WHEN d.date_key IS NULL THEN 1 ELSE 0 END)
        AS unmatched_date_keys

FROM dbo.fact_price f

LEFT JOIN dbo.dim_product p
    ON f.product_key = p.product_key

LEFT JOIN dbo.dim_seller s
    ON f.seller_key = s.seller_key

LEFT JOIN dbo.dim_date d
    ON f.date_key = d.date_key;





    SELECT TABLE_SCHEMA, TABLE_NAME
FROM INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA = 'dbo'
ORDER BY TABLE_NAME;

SELECT COUNT(*) AS total_rows
FROM dbo.Fact_price;



