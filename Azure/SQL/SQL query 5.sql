SELECT
    status,
    COUNT(*) AS files_count
FROM silver_load_control
GROUP BY status;



SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT source_file) AS distinct_files,
    COUNT(*) - COUNT(DISTINCT CONCAT(
        asin, '|',
        CAST(snapshot_date AS VARCHAR(10)), '|',
        COALESCE(seller_name, 'Unknown')
    )) AS duplicate_business_keys
FROM silver_price
WHERE is_synthetic = 1;


SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT source_file) AS distinct_files
FROM silver_price
WHERE is_synthetic = 1;