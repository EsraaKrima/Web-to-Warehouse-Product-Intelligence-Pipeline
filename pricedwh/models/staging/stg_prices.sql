{{ config(materialized='view') }}

select
    source_file,
    case when lower(cast(is_synthetic as varchar(10))) in ('true','1') then 1 else 0 end as is_synthetic,
    cast(url as nvarchar(1000)) as url,
    case when charindex('/dp/', url) > 0
         then substring(url, charindex('/dp/', url) + 4, 10) end as asin,
    cast(name as nvarchar(500)) as name,
    cast(brandName as nvarchar(200)) as brand_name,
    try_cast(price as decimal(10,2)) as price,
    try_cast(regularPrice as decimal(10,2)) as regular_price,
    try_cast(ratingValue as decimal(2,1)) as rating,
    try_cast(reviewCount as int) as review_count,
    cast(seller_name as nvarchar(300)) as seller_name,
    cast(try_cast(dateDownloaded as datetimeoffset) as date) as observation_date,
    case when lower(availability) in ('instock','true') then 1
         when lower(availability) in ('outofstock','false') then 0 end as in_stock
from {{ source('raw', 'stg_products') }}