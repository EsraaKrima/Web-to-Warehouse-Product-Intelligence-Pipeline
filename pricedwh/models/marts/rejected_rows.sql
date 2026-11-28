{{ config(materialized='table') }}

select *,
    case when price is null then 'no_price'
         when asin is null or len(asin) <> 10 then 'bad_url' end as reason
from {{ ref('stg_prices') }}
where price is null or asin is null or len(asin) <> 10