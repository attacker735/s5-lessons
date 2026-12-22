import logging

import pendulum
from airflow.decorators import dag, task

from lib import ConnectionBuilder
from dm_users_dag.settlement_report_loader import SettlementReportLoader
from dm_users_dag.courier_ledger_loader import CourierLedgerLoader

log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/15 * * * *',
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=['sprint5', 'cdm', 'dm_settlement_report', 'dm_courier_ledger'],
    is_paused_upon_creation=True
)
def sprint5_dds_dm_settlement_report():
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    @task()
    def load_dm_settlement_report():
        SettlementReportLoader(dwh_pg_connect, log).run_copy()

    @task()
    def load_dm_courier_ledger():
        CourierLedgerLoader(dwh_pg_connect, log).run_copy()

    load_dm_settlement_report()  # type: ignore
    load_dm_courier_ledger()     # type: ignore


dm_settlement_report_dag = sprint5_dds_dm_settlement_report()  # noqa