import json
from datetime import datetime
from logging import Logger

from lib import PgConnect
from lib.dict_util import json2str
from dm_users_dag.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting


class FctProductSalesLoader:
    _LOG_THRESHOLD = 100

    WF_KEY = "fct_product_sales_origin_to_dds_workflow"
    LAST_LOADED_TS_KEY = "last_loaded_ts"

    def __init__(self, pg_dest: PgConnect, logger: Logger) -> None:
        self.pg_dest = pg_dest
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = logger

    def run_copy(self) -> int:
        with self.pg_dest.connection() as conn:
            wf_setting = self.settings_repository.get_setting(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={
                        self.LAST_LOADED_TS_KEY: datetime(2022, 1, 1).isoformat()
                    }
                )

            last_loaded_ts = datetime.fromisoformat(
                wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY]
            )
            self.log.info(f"starting to load from last checkpoint: {last_loaded_ts}")

            # 1. Читаем заказы, обновлённые после курсора
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT object_id, object_value, update_ts
                      FROM stg.ordersystem_orders
                     WHERE update_ts > %(ts)s
                     ORDER BY update_ts ASC;
                    """,
                    {"ts": last_loaded_ts}
                )
                rows = cur.fetchall()

            self.log.info(f"Found {len(rows)} orders to process for fct_product_sales.")
            if not rows:
                self.log.info("Quitting.")
                return 0

            inserted = 0
            with conn.cursor() as cur:
                # Кэши: product_id (строковый из источника) -> dm_products.id
                cur.execute(
                    """
                    SELECT p.id, p.product_id, p.restaurant_id
                      FROM dds.dm_products p;
                    """
                )
                product_map = {}
                for pk, src_id, rest_pk in cur.fetchall():
                    product_map[src_id] = (pk, rest_pk)

                # order_key (строковый) -> dm_orders.id
                cur.execute("SELECT id, order_key FROM dds.dm_orders;")
                order_map = {r[1]: r[0] for r in cur.fetchall()}

                # Бонусные транзакции из подсистемы бонусов:
                # ищем по order_id (это order_key) и product_id
                # В stg.bonussystem_events лежат события bonus_transaction
                cur.execute(
                    """
                    SELECT event_value
                      FROM stg.bonussystem_events
                     WHERE event_type = 'bonus_transaction';
                    """
                )
                bonus_events = cur.fetchall()

                # Строим карту: (order_key, product_id) -> (bonus_payment, bonus_grant)
                bonus_map = {}
                for (event_value,) in bonus_events:
                    try:
                        ev = json.loads(event_value) if isinstance(event_value, str) else event_value
                    except (json.JSONDecodeError, TypeError):
                        continue

                    order_key = ev.get("order_id")
                    if not order_key:
                        continue

                    for pp in ev.get("product_payments") or []:
                        pid = pp.get("product_id")
                        if not pid:
                            continue
                        bonus_map[(order_key, pid)] = (
                            float(pp.get("bonus_payment") or 0),
                            float(pp.get("bonus_grant") or 0),
                        )

                for i, (object_id, object_value, update_ts) in enumerate(rows, start=1):
                    if isinstance(object_value, str):
                        object_value = json.loads(object_value)

                    # Берём только финальные статусы
                    status = (object_value.get("final_status") or "").lower()
                    if status not in ("closed", "cancelled", "canceled"):
                        continue

                    order_pk = order_map.get(object_id)
                    if not order_pk:
                        self.log.debug(f"skip order {object_id}: not in dm_orders")
                        continue

                    restaurant_src = (object_value.get("restaurant") or {}).get("id")
                    if not restaurant_src:
                        continue

                    for item in object_value.get("order_items") or []:
                        product_src = item.get("id")
                        if not product_src:
                            continue

                        prod_info = product_map.get(product_src)
                        if not prod_info:
                            self.log.debug(
                                f"skip product {product_src} in order {object_id}: not in dm_products"
                            )
                            continue

                        product_pk, prod_rest_pk = prod_info

                        # Проверяем, что продукт относится к тому же ресторану
                        # (если в dm_products product_id уникален в рамках ресторана)
                        # Если product_id глобально уникален — проверку можно убрать.
                        count = int(item.get("quantity") or 0)
                        price = float(item.get("price") or 0)
                        total_sum = round(price * count, 5)

                        bp, bg = bonus_map.get((object_id, product_src), (0.0, 0.0))

                        cur.execute(
                            """
                            INSERT INTO dds.fct_product_sales
                                (product_id, order_id, count, price, total_sum,
                                 bonus_payment, bonus_grant)
                            VALUES (
                                %(product_id)s,
                                %(order_id)s,
                                %(count)s,
                                %(price)s,
                                %(total_sum)s,
                                %(bonus_payment)s,
                                %(bonus_grant)s
                            )
                            ON CONFLICT (order_id, product_id) DO UPDATE
                            SET
                                count         = EXCLUDED.count,
                                price         = EXCLUDED.price,
                                total_sum     = EXCLUDED.total_sum,
                                bonus_payment = EXCLUDED.bonus_payment,
                                bonus_grant   = EXCLUDED.bonus_grant;
                            """,
                            {
                                "product_id": product_pk,
                                "order_id": order_pk,
                                "count": count,
                                "price": price,
                                "total_sum": total_sum,
                                "bonus_payment": bp,
                                "bonus_grant": bg,
                            }
                        )
                        if cur.rowcount > 0:
                            inserted += 1

                    if i % self._LOG_THRESHOLD == 0:
                        self.log.info(
                            f"processed {i} of {len(rows)} orders for fct_product_sales."
                        )

            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = max(
                r[2] for r in rows
            ).isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(
                conn, wf_setting.workflow_key, wf_setting_json
            )

            self.log.info(
                f"Finishing work. Inserted {inserted} fact rows. "
                f"Last checkpoint: {wf_setting_json}"
            )
            return inserted