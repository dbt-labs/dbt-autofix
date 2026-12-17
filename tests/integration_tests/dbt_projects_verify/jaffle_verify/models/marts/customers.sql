with orders as (
    select customer_id, count(*) as order_count, sum(amount) as lifetime_value
    from {{ ref('stg_orders') }}
    group by 1
)
select
    c.customer_id,
    c.first_name,
    coalesce(o.order_count, 0) as order_count,
    o.lifetime_value
from {{ ref('stg_customers') }} as c
left join orders as o on c.customer_id = o.customer_id
