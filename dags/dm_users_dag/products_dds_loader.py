import json
from datetime import datetime
from logging import Logger

from lib import PgConnect
from lib.dict_util import json2str
from dm_users_dag.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting


class ProductsDdsLoader:
    _LOG_THRESHOLD = 100

    WF_KEY = "dm_products_origin_to_dds_workflow"
    LAST_LOADED_TS_KEY = "last_loaded_ts"
    ACTIVE_TO_DEFAULT = "2099-12-31 00:00:00"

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

            # Читаем рестораны, у которых update_ts больше курсора
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT object_id, object_value, update_ts
                      FROM stg.ordersystem_restaurants
                     WHERE update_ts > %(ts)s
                     ORDER BY update_ts ASC;
                    """,
                    {"ts": last_loaded_ts}
                )
                rows = cur.fetchall()

            self.log.info(f"Found {len(rows)} restaurants to process for dm_products.")
            if not rows:
                self.log.info("Quitting.")
                return 0

            # restaurant_id (строковый из источника) -> суррогатный id из dds.dm_restaurants
            with conn.cursor() as cur:
                cur.execute("SELECT id, restaurant_id FROM dds.dm_restaurants;")
                restaurant_map = {r[1]: r[0] for r in cur.fetchall()}

            inserted = 0
            with conn.cursor() as cur:
                for i, (object_id, object_value, update_ts) in enumerate(rows, start=1):
                    if isinstance(object_value, str):
                        object_value = json.loads(object_value)

                    rest_pk = restaurant_map.get(object_id)
                    if not rest_pk:
                        self.log.warning(
                            f"skip restaurant {object_id}: not found in dds.dm_restaurants"
                        )
                        continue

                    menu = object_value.get("menu") or []
                    if not menu:
                        self.log.debug(f"skip restaurant {object_id}: empty menu")
                        continue

                    for item in menu:
                        # В меню Mongo идентификатор продукта — поле _id
                        product_id = item.get("_id") or item.get("id")
                        product_name = item.get("name")
                        product_price = item.get("price")

                        if not product_id or product_name is None or product_price is None:
                            self.log.warning(
                                f"skip menu item in restaurant {object_id}: {item}"
                            )
                            continue

                        cur.execute(
                            """
                            INSERT INTO dds.dm_products
                                (product_id, product_name, product_price,
                                 active_from, active_to, restaurant_id)
                            VALUES (
                                %(product_id)s,
                                %(product_name)s,
                                %(product_price)s,
                                %(active_from)s,
                                %(active_to)s,
                                %(restaurant_id)s
                            )
                            ON CONFLICT (product_id, restaurant_id) DO UPDATE
                            SET
                                product_name  = EXCLUDED.product_name,
                                product_price = EXCLUDED.product_price,
                                active_from   = EXCLUDED.active_from,
                                active_to     = EXCLUDED.active_to;
                            """,
                            {
                                "product_id": str(product_id),
                                "product_name": product_name,
                                "product_price": product_price,
                                "active_from": update_ts,
                                "active_to": self.ACTIVE_TO_DEFAULT,
                                "restaurant_id": rest_pk,
                            }
                        )
                        if cur.rowcount > 0:
                            inserted += 1

                    if i % self._LOG_THRESHOLD == 0:
                        self.log.info(
                            f"processed {i} of {len(rows)} restaurants for dm_products."
                        )

            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = max(
                r[2] for r in rows
            ).isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(
                conn, wf_setting.workflow_key, wf_setting_json
            )

            self.log.info(
                f"Finishing work. Processed {inserted} product rows. "
                f"Last checkpoint: {wf_setting_json}"
            )
            return inserted