import json
from datetime import datetime
from logging import Logger

from lib import PgConnect
from lib.dict_util import json2str
from dm_users_dag.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting


class OrdersDdsLoader:
    _LOG_THRESHOLD = 100

    WF_KEY = "dm_orders_origin_to_dds_workflow"
    LAST_LOADED_TS_KEY = "last_loaded_ts"

    FINAL_STATUSES = {'closed', 'cancelled', 'canceled'}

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

            self.log.info(f"Found {len(rows)} orders to process for dm_orders.")
            if not rows:
                self.log.info("Quitting.")
                return 0

            inserted = 0
            with conn.cursor() as cur:
                # Кэши измерений: чтобы не делать отдельный SELECT на каждый заказ
                cur.execute("SELECT id, restaurant_id FROM dds.dm_restaurants;")
                restaurant_map = {r[1]: r[0] for r in cur.fetchall()}

                cur.execute("SELECT id, user_id FROM dds.dm_users;")
                user_map = {r[1]: r[0] for r in cur.fetchall()}

                cur.execute("SELECT id, ts FROM dds.dm_timestamps;")
                timestamp_map = {r[1]: r[0] for r in cur.fetchall()}

                for i, (object_id, object_value, update_ts) in enumerate(rows, start=1):
                    if isinstance(object_value, str):
                        object_value = json.loads(object_value)

                    # Берём только финальные статусы
                    status = (object_value.get("final_status") or "").lower()
                    if status not in self.FINAL_STATUSES:
                        self.log.debug(
                            f"skip order {object_id}: final_status={status!r}"
                        )
                        continue

                    # Ссылки на измерения
                    restaurant_src = (object_value.get("restaurant") or {}).get("id")
                    user_src = (object_value.get("user") or {}).get("id")
                    date_str = object_value.get("date")

                    if not restaurant_src or not user_src or not date_str:
                        self.log.warning(
                            f"skip order {object_id}: missing references "
                            f"(restaurant={restaurant_src}, user={user_src}, date={date_str})"
                        )
                        continue

                    rest_pk = restaurant_map.get(restaurant_src)
                    user_pk = user_map.get(user_src)

                    try:
                        ts = datetime.fromisoformat(
                            str(date_str).replace("Z", "+00:00")
                        ).replace(tzinfo=None)
                    except ValueError:
                        self.log.warning(
                            f"skip order {object_id}: cannot parse date {date_str}"
                        )
                        continue

                    ts_pk = timestamp_map.get(ts)
                    if not ts_pk:
                        self.log.warning(
                            f"skip order {object_id}: timestamp {ts} not found in dm_timestamps"
                        )
                        continue

                    if not rest_pk or not user_pk:
                        self.log.warning(
                            f"skip order {object_id}: restaurant/user not found "
                            f"(restaurant_pk={rest_pk}, user_pk={user_pk})"
                        )
                        continue

                    cur.execute(
                        """
                        INSERT INTO dds.dm_orders
                            (order_key, order_status, restaurant_id, timestamp_id, user_id)
                        VALUES (
                            %(order_key)s,
                            %(order_status)s,
                            %(restaurant_id)s,
                            %(timestamp_id)s,
                            %(user_id)s
                        )
                        ON CONFLICT (order_key) DO UPDATE
                        SET
                            order_status  = EXCLUDED.order_status,
                            restaurant_id = EXCLUDED.restaurant_id,
                            timestamp_id  = EXCLUDED.timestamp_id,
                            user_id       = EXCLUDED.user_id;
                        """,
                        {
                            "order_key": object_id,
                            "order_status": status.upper(),
                            "restaurant_id": rest_pk,
                            "timestamp_id": ts_pk,
                            "user_id": user_pk,
                        }
                    )
                    if cur.rowcount > 0:
                        inserted += 1

                    if i % self._LOG_THRESHOLD == 0:
                        self.log.info(
                            f"processed {i} of {len(rows)} orders for dm_orders."
                        )

            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = max(
                r[2] for r in rows
            ).isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(
                conn, wf_setting.workflow_key, wf_setting_json
            )

            self.log.info(
                f"Finishing work. Inserted {inserted} orders. "
                f"Last checkpoint: {wf_setting_json}"
            )
            return inserted