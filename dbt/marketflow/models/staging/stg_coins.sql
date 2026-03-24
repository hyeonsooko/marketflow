with source as (
    select distinct
        coin_id,
        symbol,
        coin_name
    from "raw".coin_prices
)

select
    {{ dbt_utils.generate_surrogate_key(['coin_id']) }}  as coin_key,
    coin_id,
    symbol,
    coin_name
from source