SELECT COUNT(*) AS total_rows
FROM dbo.bronze_bird_food_SYNTHETIC;


SELECT
    COUNT_BIG(*) AS total_rows,

    SUM(CASE WHEN seller_name IS NULL OR TRIM(seller_name) = '' THEN 1 ELSE 0 END) AS empty_seller_name,

    SUM(CASE WHEN brandName IS NULL OR TRIM(brandName) = '' THEN 1 ELSE 0 END) AS empty_brandName,

    SUM(CASE WHEN ratingValue IS NULL THEN 1 ELSE 0 END) AS empty_ratingValue,

    SUM(CASE WHEN reviewCount IS NULL THEN 1 ELSE 0 END) AS empty_reviewCount,

    SUM(CASE WHEN price IS NULL THEN 1 ELSE 0 END) AS empty_price,

    SUM(CASE WHEN snapshot_date IS NULL THEN 1 ELSE 0 END) AS empty_snapshot_date,

    SUM(CASE WHEN source_file IS NULL OR TRIM(source_file) = '' THEN 1 ELSE 0 END) AS empty_source_file

FROM dbo.bronze_bird_food_SYNTHETIC;





SELECT
    source_file,
    dateDownloaded,
    COUNT_BIG(*) AS affected_rows
FROM dbo.bronze_bird_food_SYNTHETIC
WHERE snapshot_date IS NULL
GROUP BY source_file, dateDownloaded
ORDER BY source_file, dateDownloaded;


SELECT TOP 20
    asin,
    name,
    price,
    regularPrice,
    dateDownloaded,
    source_file
FROM dbo.bronze_bird_food_SYNTHETIC
WHERE price IS NULL;




SELECT
    COUNT_BIG(*) AS total_rows,
    SUM(CASE WHEN asin = 'true' THEN 1 ELSE 0 END) AS asin_true_rows,
    SUM(CASE WHEN asin IS NULL OR TRIM(asin) = '' THEN 1 ELSE 0 END) AS empty_asin_rows,
    SUM(CASE WHEN price IS NULL AND regularPrice IS NULL THEN 1 ELSE 0 END) AS both_prices_null,
    SUM(CASE WHEN price IS NULL AND regularPrice IS NOT NULL THEN 1 ELSE 0 END) AS price_null_regularPrice_available
FROM dbo.bronze_bird_food_SYNTHETIC;



SELECT TOP 20 *
FROM dbo.bronze_bird_food_SYNTHETIC
WHERE asin = 'true';


SELECT
    COUNT_BIG(*) AS affected_rows,
    SUM(CASE WHEN price IS NULL THEN 1 ELSE 0 END) AS null_price,
    SUM(CASE WHEN ratingValue IS NULL THEN 1 ELSE 0 END) AS null_rating,
    SUM(CASE WHEN regularPrice IS NULL THEN 1 ELSE 0 END) AS null_regularPrice,
    SUM(CASE WHEN reviewCount IS NULL THEN 1 ELSE 0 END) AS null_reviewCount,
    SUM(CASE WHEN seller_name IS NULL OR TRIM(seller_name) = '' THEN 1 ELSE 0 END) AS empty_seller,
    SUM(CASE WHEN url IS NULL OR TRIM(url) = '' THEN 1 ELSE 0 END) AS empty_url,
    SUM(CASE WHEN is_synthetic IS NULL THEN 1 ELSE 0 END) AS null_is_synthetic,
    SUM(CASE WHEN snapshot_date IS NULL THEN 1 ELSE 0 END) AS null_snapshot_date
FROM dbo.bronze_bird_food_SYNTHETIC
WHERE asin = 'true';


SELECT
    asin,
    COUNT_BIG(*) AS rows_count
FROM dbo.bronze_bird_food_SYNTHETIC
GROUP BY asin
ORDER BY rows_count DESC;