{{ config(materialized='table') }}

select row_number() over (order by seller_name) as seller_key, seller_name
from (
    select distinct seller_name
    from {{ ref('stg_prices') }}
    where price is not null and len(asin) = 10 and seller_name is not null
) as s