from logging import Logger

from lib import PgConnect


class SettlementReportLoader:
    def __init__(self, pg_dest: PgConnect, logger: Logger) -> None:
        self.pg_dest = pg_dest
        self.log = logger

    def run_copy(self) -> int:
        with self.pg_dest.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    WITH order_facts AS (
                        SELECT
                            o.id                AS order_id,
                            o.restaurant_id,
                            t.date              AS order_date,
                            COALESCE(SUM(f.total_sum), 0)     AS total_sum,
                            COALESCE(SUM(f.bonus_payment), 0) AS bonus_payment,
                            COALESCE(SUM(f.bonus_grant), 0)   AS bonus_grant
                          FROM dds.dm_orders o
                          JOIN dds.dm_timestamps t ON t.id = o.timestamp_id
                          LEFT JOIN dds.fct_product_sales f ON f.order_id = o.id
                         WHERE o.order_status = 'CLOSED'
                         GROUP BY o.id, o.restaurant_id, t.date
                    ),
                    aggregated AS (
                        SELECT
                            restaurant_id,
                            order_date AS settlement_date,
                            COUNT(*)                       AS orders_count,
                            SUM(total_sum)                 AS orders_total_sum,
                            SUM(bonus_payment)             AS orders_bonus_payment_sum,
                            SUM(bonus_grant)               AS orders_bonus_granted_sum
                          FROM order_facts
                         GROUP BY restaurant_id, order_date
                    )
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
                        a.settlement_date,
                        a.orders_count,
                        ROUND(a.orders_total_sum, 2)                                   AS orders_total_sum,
                        ROUND(a.orders_bonus_payment_sum, 2)                           AS orders_bonus_payment_sum,
                        ROUND(a.orders_bonus_granted_sum, 2)                           AS orders_bonus_granted_sum,
                        ROUND(a.orders_total_sum * 0.25, 2)                            AS order_processing_fee,
                        ROUND(a.orders_total_sum
                              - a.orders_bonus_payment_sum
                              - a.orders_total_sum * 0.25, 2)                          AS restaurant_reward_sum
                      FROM aggregated a
                      JOIN dds.dm_restaurants r ON r.id = a.restaurant_id
                    ON CONFLICT (restaurant_id, settlement_date) DO UPDATE
                    SET
                        restaurant_name          = EXCLUDED.restaurant_name,
                        orders_count             = EXCLUDED.orders_count,
                        orders_total_sum         = EXCLUDED.orders_total_sum,
                        orders_bonus_payment_sum = EXCLUDED.orders_bonus_payment_sum,
                        orders_bonus_granted_sum = EXCLUDED.orders_bonus_granted_sum,
                        order_processing_fee     = EXCLUDED.order_processing_fee,
                        restaurant_reward_sum    = EXCLUDED.restaurant_reward_sum;
                    """
                )
                rowcount = cur.rowcount
            self.log.info(f"cdm.dm_settlement_report updated: {rowcount} rows affected.")
            return rowcount