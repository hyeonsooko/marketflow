with prices as (
    select * from {{ ref('stg_coin_prices') }}
    where is_valid = true
),

with_prev as (
    select
        *,
        lag(price_usd) over (
            partition by coin_id
            order by price_date
        ) as prev_day_price
    from prices
)

select
    coin_id,
    symbol,
    price_date,
    price_usd,
    prev_day_price,
    market_cap_usd,
    volume_usd,

    case
        when prev_day_price is not null and prev_day_price > 0
        then round(((price_usd - prev_day_price) / prev_day_price) * 100, 4)
        else null
    end                                             as daily_return_pct,

    case
        when prev_day_price is null  then 'unknown'
        when price_usd > prev_day_price then 'up'
        when price_usd < prev_day_price then 'down'
        else 'flat'
    end                                             as price_direction

from with_prev