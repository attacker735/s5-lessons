import logging

import pendulum
from airflow.decorators import dag, task
from airflow.models.variable import Variable

from finalproject.delivery_api_reader import DeliveryApiReader
from finalproject.delivery_pg_saver import DeliveryPgSaver
from finalproject.delivery_stg_loader import DeliveryStgLoader
from lib import ConnectionBuilder

log = logging.getLogger(__name__)


@dag(
    dag_id="sprint5_finalproject_stg_delivery_system",
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "finalproject", "stg", "delivery_system"],
    is_paused_upon_creation=True,
)
def sprint5_finalproject_stg_delivery_system():
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    @task()
    def load_couriers():
        reader = DeliveryApiReader(
            base_url=Variable.get("DELIVERY_SYSTEM_BASE_URL"),
            nickname=Variable.get("DELIVERY_SYSTEM_NICKNAME"),
            cohort=Variable.get("DELIVERY_SYSTEM_COHORT"),
            api_key=Variable.get("DELIVERY_SYSTEM_API_KEY"),
            limit=50,
        )
        loader = DeliveryStgLoader(reader, dwh_pg_connect, DeliveryPgSaver(), log)
        loader.run_couriers()

    @task()
    def load_deliveries():
        reader = DeliveryApiReader(
            base_url=Variable.get("DELIVERY_SYSTEM_BASE_URL"),
            nickname=Variable.get("DELIVERY_SYSTEM_NICKNAME"),
            cohort=Variable.get("DELIVERY_SYSTEM_COHORT"),
            api_key=Variable.get("DELIVERY_SYSTEM_API_KEY"),
            limit=50,
        )
        loader = DeliveryStgLoader(reader, dwh_pg_connect, DeliveryPgSaver(), log)
        loader.run_deliveries()

    load_couriers()
    load_deliveries()


delivery_system_stg_dag = sprint5_finalproject_stg_delivery_system()