
{{ config(materialized='view') }}

with source_data as (

    select
        source_file,
        is_synthetic,
        asin,
        url,
        name,
        brandName,
        price,
        regularPrice,
        ratingValue,
        reviewCount,
        seller_name,
        dateDownloaded,
        availability

    from {{ source('raw', 'stg_products') }}

),

normalized as (

    select
        cast(source_file as nvarchar(500)) as source_file,

        cast(
            case
                when lower(cast(is_synthetic as varchar(10))) in ('true', '1')
                then 1
                else 0
            end
        as int) as is_synthetic,

        cast(asin as nvarchar(50)) as asin,
        cast(url as nvarchar(1000)) as url,
        cast(name as nvarchar(500)) as name,
        cast(brandName as nvarchar(200)) as brand_name,

        try_cast(price as decimal(10,2)) as price,
        try_cast(regularPrice as decimal(10,2)) as regular_price,
        try_cast(ratingValue as decimal(2,1)) as rating,
        try_cast(reviewCount as int) as review_count,

        cast(seller_name as nvarchar(300)) as seller_name,

        cast(
            try_cast(dateDownloaded as datetimeoffset)
            as date
        ) as observation_date,

        case
            when lower(availability) in ('instock', 'true') then 1
            when lower(availability) in ('outofstock', 'false') then 0
            else null
        end as in_stock

    from source_data

),

final as (

    select
        case
            when asin is not null
             and observation_date is not null
             and source_file is not null
            then concat(
                asin,
                '|',
                convert(varchar(8), observation_date, 112),
                '|',
                source_file
            )
        end as price_key,

        source_file,
        is_synthetic,
        asin,
        url,
        name,
        brand_name,
        price,
        regular_price,
        rating,
        review_count,
        seller_name,
        observation_date,
        in_stock

    from normalized

)

select *
from final

