select
    id as order_id,
    user_id as customer_id,
    order_date,
    status,
    {{ cents_to_dollars('amount') }} as amount
from {{ ref('raw_orders') }}
{% if target.name != 'prod' %}
where order_date >= '2018-01-01'
{% endif %}
