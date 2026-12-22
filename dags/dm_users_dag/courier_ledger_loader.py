from logging import Logger

from lib import PgConnect


class CourierLedgerLoader:
    def __init__(self, pg_dest: PgConnect, logger: Logger) -> None:
        self.pg_dest = pg_dest
        self.log = logger

    def run_copy(self) -> int:
        with self.pg_dest.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    WITH delivery_facts AS (
                        SELECT
                            c.courier_id,
                            c.courier_name,
                            t.year  AS settlement_year,
                            t.month AS settlement_month,
                            o.id    AS order_id,
                            d.rate,
                            d.tip_sum,
                            d.order_sum
                          FROM dds.fct_deliveries d
                          JOIN dds.dm_orders o      ON o.id = d.order_id
                          JOIN dds.dm_timestamps t  ON t.id = d.timestamp_id
                          JOIN dds.dm_couriers c    ON c.id = o.courier_id
                         WHERE o.order_status = 'CLOSED'
                    ),
                    aggregated AS (
                        SELECT
                            courier_id,
                            courier_name,
                            settlement_year,
                            settlement_month,
                            COUNT(DISTINCT order_id)        AS orders_count,
                            SUM(order_sum)                  AS orders_total_sum,
                            AVG(rate)                       AS rate_avg,
                            SUM(order_sum) * 0.25           AS order_processing_fee,
                            SUM(order_sum) - SUM(order_sum) * 0.25 + SUM(tip_sum) AS courier_reward_sum
                          FROM delivery_facts
                         GROUP BY courier_id, courier_name, settlement_year, settlement_month
                    )
                    INSERT INTO cdm.dm_courier_ledger (
                        courier_id,
                        courier_name,
                        settlement_year,
                        settlement_month,
                        orders_count,
                        orders_total_sum,
                        rate_avg,
                        order_processing_fee,
                        courier_reward_sum
                    )
                    SELECT
                        courier_id,
                        courier_name,
                        settlement_year,
                        settlement_month,
                        orders_count,
                        ROUND(orders_total_sum, 2),
                        ROUND(rate_avg, 2),
                        ROUND(order_processing_fee, 2),
                        ROUND(courier_reward_sum, 2)
                      FROM aggregated
                    ON CONFLICT (courier_id, settlement_year, settlement_month) DO UPDATE
                    SET
                        courier_name         = EXCLUDED.courier_name,
                        orders_count         = EXCLUDED.orders_count,
                        orders_total_sum     = EXCLUDED.orders_total_sum,
                        rate_avg             = EXCLUDED.rate_avg,
                        order_processing_fee = EXCLUDED.order_processing_fee,
                        courier_reward_sum   = EXCLUDED.courier_reward_sum;
                    """
                )
                rowcount = cur.rowcount
            self.log.info(f"cdm.dm_courier_ledger updated: {rowcount} rows affected.")
            return rowcount