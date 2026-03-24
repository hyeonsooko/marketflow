with fact as (
    select * from {{ ref('fact_prices') }}
)

select
    coin_id,
    symbol,
    price_date,
    price_usd,
    daily_return_pct,

    round(avg(daily_return_pct) over (
        partition by coin_id
        order by price_date
        rows between 6 preceding and current row
    ), 4)                                           as rolling_7d_avg_return,

    round(avg(daily_return_pct) over (
        partition by coin_id
        order by price_date
        rows between 29 preceding and current row
    ), 4)                                           as rolling_30d_avg_return,

    max(price_usd) over (
        partition by coin_id
        order by price_date
        rows between 6 preceding and current row
    )                                               as rolling_7d_high,

    min(price_usd) over (
        partition by coin_id
        order by price_date
        rows between 6 preceding and current row
    )                                               as rolling_7d_low

from fact