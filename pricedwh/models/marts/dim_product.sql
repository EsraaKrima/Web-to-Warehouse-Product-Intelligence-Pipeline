{{ config(materialized='table') }}

select row_number() over (order by asin) as product_key,
       asin, max(name) as name, max(brand_name) as brand_name, max(url) as url
from {{ ref('stg_prices') }}
where price is not null and len(asin) = 10
group by asin