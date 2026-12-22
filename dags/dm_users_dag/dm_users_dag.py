import logging

import pendulum
from airflow.decorators import dag, task

from lib import ConnectionBuilder
from dm_users_dag.users_dds_loader import UsersDdsLoader
from dm_users_dag.restaurants_dds_loader import RestaurantsDdsLoader
from dm_users_dag.timestamps_dds_loader import TimestampsDdsLoader
from dm_users_dag.products_dds_loader import ProductsDdsLoader
from dm_users_dag.orders_dds_loader import OrdersDdsLoader
from dm_users_dag.fct_product_sales_loader import FctProductSalesLoader

log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/15 * * * *',
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=['sprint5', 'dds', 'dm_users', 'dm_restaurants', 'dm_timestamps',
          'dm_products', 'dm_orders', 'fct_product_sales'],
    is_paused_upon_creation=True
)
def sprint5_dds_dm_users():
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    @task()
    def load_dm_users():
        UsersDdsLoader(dwh_pg_connect, log).run_copy()

    @task()
    def load_dm_restaurants():
        RestaurantsDdsLoader(dwh_pg_connect, log).run_copy()

    @task()
    def load_dm_timestamps():
        TimestampsDdsLoader(dwh_pg_connect, log).run_copy()

    @task()
    def load_dm_products():
        ProductsDdsLoader(dwh_pg_connect, log).run_copy()

    @task()
    def load_dm_orders():
        OrdersDdsLoader(dwh_pg_connect, log).run_copy()

    @task()
    def load_fct_product_sales():
        FctProductSalesLoader(dwh_pg_connect, log).run_copy()

    users_task = load_dm_users()
    restaurants_task = load_dm_restaurants()
    timestamps_task = load_dm_timestamps()
    products_task = load_dm_products()
    orders_task = load_dm_orders()
    fct_task = load_fct_product_sales()

    # Зависимости:
    # dm_products зависит от dm_restaurants
    # dm_orders зависит от dm_restaurants, dm_users, dm_timestamps
    # fct_product_sales зависит от dm_orders и dm_products
    restaurants_task >> products_task
    [restaurants_task, users_task, timestamps_task] >> orders_task
    [orders_task, products_task] >> fct_task

    users_task          # type: ignore
    restaurants_task    # type: ignore
    timestamps_task     # type: ignore
    products_task       # type: ignore
    orders_task         # type: ignore
    fct_task            # type: ignore


dm_users_dag = sprint5_dds_dm_users()  # noqa