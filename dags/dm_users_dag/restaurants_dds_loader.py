import json
from datetime import datetime
from logging import Logger

from lib import PgConnect
from lib.dict_util import json2str
from dm_users_dag.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting


class RestaurantsDdsLoader:
    _LOG_THRESHOLD = 100

    WF_KEY = "dm_restaurants_origin_to_dds_workflow"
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

            self.log.info(f"Found {len(rows)} rows to load into dds.dm_restaurants.")
            if not rows:
                self.log.info("Quitting.")
                return 0

            with conn.cursor() as cur:
                for i, (object_id, object_value, update_ts) in enumerate(rows, start=1):
                    if isinstance(object_value, str):
                        object_value = json.loads(object_value)

                    cur.execute(
                        """
                        INSERT INTO dds.dm_restaurants
                            (restaurant_id, restaurant_name, active_from, active_to)
                        VALUES (
                            %(restaurant_id)s,
                            %(restaurant_name)s,
                            %(active_from)s,
                            %(active_to)s
                        )
                        ON CONFLICT (restaurant_id) DO UPDATE
                        SET
                            restaurant_name = EXCLUDED.restaurant_name,
                            active_from     = EXCLUDED.active_from,
                            active_to       = EXCLUDED.active_to;
                        """,
                        {
                            "restaurant_id": object_id,
                            "restaurant_name": object_value.get("name"),
                            "active_from": update_ts,
                            "active_to": self.ACTIVE_TO_DEFAULT,
                        }
                    )

                    if i % self._LOG_THRESHOLD == 0:
                        self.log.info(f"processed {i} of {len(rows)} restaurants.")

            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = max(
                r[2] for r in rows
            ).isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(
                conn, wf_setting.workflow_key, wf_setting_json
            )

            self.log.info(f"Finishing work. Last checkpoint: {wf_setting_json}")
            return len(rows)