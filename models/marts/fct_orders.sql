select
    order_id,
    customer_id,
    order_date,
    order_total as amount
from {{ ref('stg_jaffle_shop__orders') }}
