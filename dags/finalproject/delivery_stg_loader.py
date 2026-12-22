from datetime import datetime
from logging import Logger
from typing import Any

from finalproject.delivery_api_reader import DeliveryApiReader
from finalproject.delivery_pg_saver import DeliveryPgSaver
from lib import PgConnect


def _parse_dt(value: Any) -> datetime:
    if value is None:
        return datetime.utcnow()
    s = str(value).strip()
    # API отдаёт "YYYY-MM-DD HH:MM:SS", но на всякий случай поддерживаем ISO с T/Z
    s = s.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(s).replace(tzinfo=None)
    except ValueError:
        return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")


class DeliveryStgLoader:
    def __init__(self, reader: DeliveryApiReader, pg_dest: PgConnect, saver: DeliveryPgSaver, logger: Logger) -> None:
        self.reader = reader
        self.pg_dest = pg_dest
        self.saver = saver
        self.log = logger

    def run_couriers(self) -> int:
        couriers = self.reader.get_couriers(days=7)
        self.log.info(f"Found {len(couriers)} couriers from API.")
        with self.pg_dest.connection() as conn:
            for doc in couriers:
                object_id = str(doc.get("_id") or doc.get("courier_id"))
                update_ts = _parse_dt(doc.get("update_ts"))
                self.saver.save_courier(conn, object_id, update_ts, doc)
        return len(couriers)

    def run_deliveries(self) -> int:
        deliveries = self.reader.get_deliveries(days=7)
        self.log.info(f"Found {len(deliveries)} deliveries from API.")
        with self.pg_dest.connection() as conn:
            for doc in deliveries:
                object_id = str(doc["delivery_id"])
                update_ts = _parse_dt(doc.get("delivery_ts") or doc.get("order_ts"))
                self.saver.save_delivery(conn, object_id, update_ts, doc)
        return len(deliveries)