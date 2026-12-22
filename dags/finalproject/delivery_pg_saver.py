from datetime import datetime
from typing import Any

from lib.dict_util import json2str
from psycopg import Connection


class DeliveryPgSaver:
    def save_courier(self, conn: Connection, object_id: str, update_ts: datetime, val: Any) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stg.deliverysystem_couriers (object_id, object_value, update_ts)
                VALUES (%(id)s, %(val)s, %(update_ts)s)
                ON CONFLICT (object_id) DO UPDATE
                SET object_value = EXCLUDED.object_value,
                    update_ts    = EXCLUDED.update_ts;
                """,
                {"id": object_id, "val": json2str(val), "update_ts": update_ts},
            )

    def save_delivery(self, conn: Connection, object_id: str, update_ts: datetime, val: Any) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stg.deliverysystem_deliveries (object_id, object_value, update_ts)
                VALUES (%(id)s, %(val)s, %(update_ts)s)
                ON CONFLICT (object_id) DO UPDATE
                SET object_value = EXCLUDED.object_value,
                    update_ts    = EXCLUDED.update_ts;
                """,
                {"id": object_id, "val": json2str(val), "update_ts": update_ts},
            )