import json
from datetime import datetime
from logging import Logger

from lib import PgConnect
from lib.dict_util import json2str
from dm_users_dag.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting


class TimestampsDdsLoader:
    _LOG_THRESHOLD = 100

    WF_KEY = "dm_timestamps_origin_to_dds_workflow"
    LAST_LOADED_TS_KEY = "last_loaded_ts"

    # Финальные статусы (без учёта регистра)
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

            self.log.info(f"Found {len(rows)} orders to process for dm_timestamps.")
            if not rows:
                self.log.info("Quitting.")
                return 0

            inserted = 0
            with conn.cursor() as cur:
                for i, (object_id, object_value, update_ts) in enumerate(rows, start=1):
                    if isinstance(object_value, str):
                        object_value = json.loads(object_value)

                    # Финальный статус лежит в поле final_status
                    status = (object_value.get("final_status") or "").lower()
                    if status not in self.FINAL_STATUSES:
                        self.log.debug(f"skip order {object_id}: final_status={status!r}")
                        continue

                    date_str = object_value.get("date")
                    if not date_str:
                        self.log.warning(f"skip order {object_id}: no date")
                        continue

                    try:
                        ts = datetime.fromisoformat(
                            str(date_str).replace("Z", "+00:00")
                        )
                    except ValueError:
                        self.log.warning(
                            f"cannot parse date for order {object_id}: {date_str}"
                        )
                        continue

                    cur.execute(
                        """
                        INSERT INTO dds.dm_timestamps
                            (ts, year, month, day, date, time)
                        VALUES (
                            %(ts)s,
                            %(year)s,
                            %(month)s,
                            %(day)s,
                            %(date)s,
                            %(time)s
                        )
                        ON CONFLICT (ts) DO NOTHING;
                        """,
                        {
                            "ts": ts.replace(tzinfo=None),
                            "year": ts.year,
                            "month": ts.month,
                            "day": ts.day,
                            "date": ts.date(),
                            "time": ts.time().replace(microsecond=0),
                        }
                    )
                    if cur.rowcount > 0:
                        inserted += 1

                    if i % self._LOG_THRESHOLD == 0:
                        self.log.info(
                            f"processed {i} of {len(rows)} orders for dm_timestamps."
                        )

            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = max(
                r[2] for r in rows
            ).isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(
                conn, wf_setting.workflow_key, wf_setting_json
            )

            self.log.info(
                f"Finishing work. Inserted {inserted} timestamps. "
                f"Last checkpoint: {wf_setting_json}"
            )
            return inserted