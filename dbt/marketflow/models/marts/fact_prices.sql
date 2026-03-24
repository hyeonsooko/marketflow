with daily as (
    select * from {{ ref('int_daily_prices') }}
),

coins as (
    select * from {{ ref('stg_coins') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['daily.coin_id', 'daily.price_date']) }} as price_key,
    coins.coin_key,
    daily.coin_id,
    daily.symbol,
    daily.price_date,
    daily.price_usd,
    daily.prev_day_price,
    daily.daily_return_pct,
    daily.price_direction,
    daily.market_cap_usd,
    daily.volume_usd

from daily
left join coins using (coin_id)