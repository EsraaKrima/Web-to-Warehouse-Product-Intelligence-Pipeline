{{ config(materialized='table') }}

-- product_key is a hash of the ASIN so it stays the same when new products arrive
-- (row_number would shift and break the incremental fact_price)
select cast(hashbytes('MD5', asin) as bigint) as product_key,
       asin, max(name) as name, max(brand_name) as brand_name, max(url) as url
from {{ ref('stg_prices') }}
where price is not null and len(asin) = 10
group by asin
