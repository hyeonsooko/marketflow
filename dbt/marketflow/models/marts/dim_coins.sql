select
    coin_key,
    coin_id,
    symbol,
    coin_name
from {{ ref('stg_coins') }}