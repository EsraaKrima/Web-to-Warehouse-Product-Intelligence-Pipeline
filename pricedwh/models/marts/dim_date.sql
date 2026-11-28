{{ config(materialized='table') }}

select distinct
    convert(int, format(observation_date, 'yyyyMMdd')) as date_key,
    observation_date as full_date,
    day(observation_date) as day,
    month(observation_date) as month,
    datename(month, observation_date) as month_name,
    datepart(quarter, observation_date) as quarter,
    year(observation_date) as year
from {{ ref('stg_prices') }}
where observation_date is not null