SELECT COUNT(*) AS total_rows
FROM Fact_price_NEW;






SELECT
    COUNT(*) AS total_rows,
    SUM(CASE WHEN product_key IS NULL THEN 1 ELSE 0 END) AS null_product_key,
    SUM(CASE WHEN seller_key IS NULL THEN 1 ELSE 0 END) AS null_seller_key,
    SUM(CASE WHEN date_key IS NULL THEN 1 ELSE 0 END) AS null_date_key,
    SUM(CASE WHEN fact_id IS NULL THEN 1 ELSE 0 END) AS null_fact_id,
    COUNT(DISTINCT fact_id) AS distinct_fact_ids
FROM Fact_price_NEW;