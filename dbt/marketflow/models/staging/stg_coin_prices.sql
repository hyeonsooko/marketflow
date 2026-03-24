with source as (
    select * from "raw".coin_prices
),

cleaned as (
    select
        coin_id,
        symbol,
        coin_name,
        date                                        as price_date,
        price_usd,
        market_cap_usd,
        volume_usd,
        dq_flag,
        ingested_at,
        processed_at,
        case when dq_flag = 'ok' then true
             else false end                         as is_valid
    from source
    where price_usd is not null
      and price_usd > 0
)

select * from cleaned