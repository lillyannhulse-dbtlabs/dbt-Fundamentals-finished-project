select
    order_id,
    customer_id,
    cast(ordered_at as date) as order_date,
    order_total
from {{ source('jaffle_shop', 'orders') }}
