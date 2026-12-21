INSERT INTO cdm.dm_settlement_report (
    restaurant_id,
    restaurant_name,
    settlement_date,
    orders_count,
    orders_total_sum,
    orders_bonus_payment_sum,
    orders_bonus_granted_sum,
    order_processing_fee,
    restaurant_reward_sum
)
SELECT
    r.restaurant_id,
    r.restaurant_name,
    t.date                                     AS settlement_date,
    COUNT(DISTINCT o.id)                       AS orders_count,
    SUM(f.total_sum)                           AS orders_total_sum,
    SUM(f.bonus_payment)                       AS orders_bonus_payment_sum,
    SUM(f.bonus_grant)                         AS orders_bonus_granted_sum,
    SUM(f.total_sum) * 0.25                    AS order_processing_fee,
    SUM(f.total_sum) - SUM(f.total_sum) * 0.25 - SUM(f.bonus_payment) AS restaurant_reward_sum
FROM dds.fct_product_sales AS f
JOIN dds.dm_orders AS o
    ON o.id = f.order_id
JOIN dds.dm_restaurants AS r
    ON r.id = o.restaurant_id
JOIN dds.dm_timestamps AS t
    ON t.id = o.timestamp_id
WHERE o.order_status = 'CLOSED'
GROUP BY
    r.restaurant_id,
    r.restaurant_name,
    t.date
ON CONFLICT (restaurant_id, settlement_date)
DO UPDATE SET
    restaurant_name          = EXCLUDED.restaurant_name,
    orders_count             = EXCLUDED.orders_count,
    orders_total_sum         = EXCLUDED.orders_total_sum,
    orders_bonus_payment_sum = EXCLUDED.orders_bonus_payment_sum,
    orders_bonus_granted_sum = EXCLUDED.orders_bonus_granted_sum,
    order_processing_fee     = EXCLUDED.order_processing_fee,
    restaurant_reward_sum    = EXCLUDED.restaurant_reward_sum;