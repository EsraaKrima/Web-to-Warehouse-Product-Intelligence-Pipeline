{{ config(materialized='table') }}

select cast(hashbytes('MD5', seller_name) as bigint) as seller_key, seller_name
from (
    select distinct seller_name
    from {{ ref('stg_prices') }}
    where price is not null and len(asin) = 10 and seller_name is not null
) as s
