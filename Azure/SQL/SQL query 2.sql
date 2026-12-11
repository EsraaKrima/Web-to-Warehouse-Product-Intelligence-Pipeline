SELECT COUNT(*) AS total_rows
FROM dbo.bronze_bird_food_SYNTHETIC;



SELECT
    COLUMN_NAME,
    DATA_TYPE,
    CHARACTER_MAXIMUM_LENGTH,
    NUMERIC_PRECISION,
    NUMERIC_SCALE
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_NAME = 'bronze_bird_food_SYNTHETIC'
ORDER BY ORDINAL_POSITION;



SELECT
    is_synthetic,
    COUNT(*) AS total_rows
FROM dbo.bronze_bird_food_SYNTHETIC
GROUP BY is_synthetic;



SELECT TOP 10
    is_synthetic,
    snapshot_date,
    price,
    source_file
FROM dbo.bronze_bird_food_SYNTHETIC;



SELECT
    is_synthetic,
    COUNT(*) AS total_rows
FROM dbo.bronze_bird_food_SYNTHETIC
GROUP BY is_synthetic;



SELECT
    source_file,
    snapshot_date,
    price,
    COUNT(*) AS rows_count
FROM dbo.bronze_bird_food_SYNTHETIC
WHERE is_synthetic IS NULL
GROUP BY source_file, snapshot_date, price;




SELECT
    COUNT(*) AS total_rows,
    SUM(CASE WHEN is_synthetic IS NULL THEN 1 ELSE 0 END) AS null_synthetic,
    SUM(CASE WHEN snapshot_date IS NULL THEN 1 ELSE 0 END) AS null_snapshot_date,
    SUM(CASE WHEN price IS NULL THEN 1 ELSE 0 END) AS null_price
FROM dbo.bronze_bird_food_SYNTHETIC;