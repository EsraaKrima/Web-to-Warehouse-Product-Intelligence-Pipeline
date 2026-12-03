{{ config(
    materialized='incremental',
    unique_key='price_key'
) }}

select
    concat(s.asin, '|', convert(varchar(8), s.observation_date, 112), '|', s.source_file) as price_key,
    p.product_key,
    convert(int, format(s.observation_date, 'yyyyMMdd')) as date_key,
    sl.seller_key,
    s.price, s.regular_price, s.rating, s.review_count, s.in_stock,
    case when s.price > 500 then 1 else 0 end as is_outlier,
    s.is_synthetic,
    s.source_file
from {{ ref('stg_prices') }} s
join {{ ref('dim_product') }} p on p.asin = s.asin
left join {{ ref('dim_seller') }} sl on sl.seller_name = s.seller_name
where s.price is not null and len(s.asin) = 10
{% if is_incremental() %}
  and s.source_file not in (select distinct source_file from {{ this }} where source_file is not null)
{% endif %}
