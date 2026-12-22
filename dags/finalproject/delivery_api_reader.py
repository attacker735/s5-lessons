import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List

import requests

log = logging.getLogger(__name__)


class DeliveryApiReader:
    def __init__(self, base_url: str, nickname: str, cohort: str, api_key: str, limit: int = 50) -> None:
        self.base_url = base_url.rstrip("/")
        self.headers = {
            "X-Nickname": nickname,
            "X-Cohort": cohort,
            "X-API-KEY": api_key,
        }
        self.limit = limit

    @staticmethod
    def _fmt(dt: datetime) -> str:
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    def _get_paged(self, endpoint: str, sort_field: str, from_dt: datetime, to_dt: datetime) -> List[Dict[str, Any]]:
        result: List[Dict[str, Any]] = []
        offset = 0
        params = {
            "from": self._fmt(from_dt),
            "to": self._fmt(to_dt),
            "sort_field": sort_field,
            "sort_direction": "asc",
            "limit": self.limit,
        }

        while True:
            params["offset"] = offset
            resp = requests.get(f"{self.base_url}/{endpoint}", headers=self.headers, params=params, timeout=60)
            if resp.status_code != 200:
                log.error(f"[{endpoint}] HTTP {resp.status_code}: {resp.text}")
                resp.raise_for_status()
            batch = resp.json()
            if not batch:
                break
            result.extend(batch)
            log.info(f"[{endpoint}] fetched {len(batch)} records, offset={offset}")
            if len(batch) < self.limit:
                break
            offset += self.limit

        return result

    def get_couriers(self, days: int = 7) -> List[Dict[str, Any]]:
        to_dt = datetime.utcnow()
        from_dt = to_dt - timedelta(days=days)
        return self._get_paged("couriers", "_id", from_dt, to_dt)

    def get_deliveries(self, days: int = 7) -> List[Dict[str, Any]]:
        to_dt = datetime.utcnow()
        from_dt = to_dt - timedelta(days=days)
        return self._get_paged("deliveries", "_id", from_dt, to_dt)