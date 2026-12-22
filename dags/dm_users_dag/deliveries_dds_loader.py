import json
from datetime import datetime
from logging import Logger

from lib import PgConnect
from lib.dict_util import json2str
from dm_users_dag.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting


def _parse_dt(value) -> datetime:
    s = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(s).replace(tzinfo=None)
    except ValueError:
        return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")


class DeliveriesDdsLoader:
    _LOG_THRESHOLD = 100

    WF_KEY = "fct_deliveries_delivery_to_dds_workflow"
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
            self.log.info(f"starting to load deliveries from last checkpoint: {last_loaded_ts}")

            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT object_id, object_value, update_ts
                      FROM stg.deliverysystem_deliveries
                     WHERE update_ts > %(ts)s
                     ORDER BY update_ts ASC;
                    """,
                    {"ts": last_loaded_ts}
                )
                rows = cur.fetchall()

            self.log.info(f"Found {len(rows)} deliveries to load into dds.fct_deliveries.")
            if not rows:
                return 0

            inserted = 0
            with conn.cursor() as cur:
                cur.execute("SELECT id, courier_id FROM dds.dm_couriers;")
                courier_map = {r[1]: r[0] for r in cur.fetchall()}

                cur.execute("SELECT id, order_key FROM dds.dm_orders;")
                order_map = {r[1]: r[0] for r in cur.fetchall()}

                for i, (object_id, object_value, update_ts) in enumerate(rows, start=1):
                    if isinstance(object_value, str):
                        object_value = json.loads(object_value)

                    order_key = str(object_value.get("order_id"))
                    courier_src = str(object_value.get("courier_id"))

                    order_pk = order_map.get(order_key)
                    courier_pk = courier_map.get(courier_src)

                    if not order_pk or not courier_pk:
                        self.log.warning(
                            f"skip delivery {object_id}: order_pk={order_pk}, courier_pk={courier_pk}"
                        )
                        continue

                    cur.execute(
                        """
                        UPDATE dds.dm_orders
                           SET courier_id = %(courier_id)s
                         WHERE id = %(order_id)s;
                        """,
                        {"courier_id": courier_pk, "order_id": order_pk}
                    )

                    date_str = (
                        object_value.get("delivery_ts")
                        or object_value.get("order_ts")
                        or update_ts.isoformat()
                    )
                    ts = _parse_dt(date_str)

                    cur.execute(
                        """
                        INSERT INTO dds.dm_timestamps (ts, year, month, day, date, time)
                        VALUES (%(ts)s, %(year)s, %(month)s, %(day)s, %(date)s, %(time)s)
                        ON CONFLICT (ts) DO NOTHING;
                        """,
                        {
                            "ts": ts,
                            "year": ts.year,
                            "month": ts.month,
                            "day": ts.day,
                            "date": ts.date(),
                            "time": ts.time().replace(microsecond=0),
                        }
                    )
                    cur.execute("SELECT id FROM dds.dm_timestamps WHERE ts = %(ts)s;", {"ts": ts})
                    ts_pk = cur.fetchone()[0]

                    rate = float(object_value.get("rate") or 0)
                    tip_sum = float(object_value.get("tip_sum") or 0)
                    order_sum = float(object_value.get("sum") or 0)

                    cur.execute(
                        """
                        INSERT INTO dds.fct_deliveries
                            (delivery_id, order_id, rate, tip_sum, order_sum, timestamp_id)
                        VALUES (
                            %(delivery_id)s,
                            %(order_id)s,
                            %(rate)s,
                            %(tip_sum)s,
                            %(order_sum)s,
                            %(timestamp_id)s
                        )
                        ON CONFLICT (delivery_id) DO UPDATE
                        SET
                            order_id     = EXCLUDED.order_id,
                            rate         = EXCLUDED.rate,
                            tip_sum      = EXCLUDED.tip_sum,
                            order_sum    = EXCLUDED.order_sum,
                            timestamp_id = EXCLUDED.timestamp_id;
                        """,
                        {
                            "delivery_id": str(object_id),
                            "order_id": order_pk,
                            "rate": rate,
                            "tip_sum": tip_sum,
                            "order_sum": order_sum,
                            "timestamp_id": ts_pk,
                        }
                    )
                    if cur.rowcount > 0:
                        inserted += 1

            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = max(
                r[2] for r in rows
            ).isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(
                conn, wf_setting.workflow_key, wf_setting_json
            )

            self.log.info(f"Finishing deliveries. Inserted {inserted}.")
            return inserted