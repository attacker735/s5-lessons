from datetime import datetime
from typing import Dict, List

from lib import MongoConnect


class OrderReader:
    def __init__(self, mc: MongoConnect) -> None:
        self.dbs = mc.client()

    def get_orders(self, load_threshold: datetime, limit) -> List[Dict]:
        # Фильтр: update_ts строго больше сохранённой отметки
        filter = {'update_ts': {'$gt': load_threshold}}

        # Сортировка обязательна при инкрементальной загрузке
        sort = [('update_ts', 1)]

        docs = list(
            self.dbs.get_collection("orders").find(
                filter=filter, sort=sort, limit=limit
            )
        )
        return docs