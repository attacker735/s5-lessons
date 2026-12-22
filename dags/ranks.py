import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

WORKFLOW_KEY = 'bonussystem_events'


def load_ranks():
    src_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')

    src_conn = src_hook.get_conn()
    try:
        with src_conn.cursor() as src_cur:
            src_cur.execute(
                "SELECT id, name, bonus_percent, min_payment_threshold FROM ranks;"
            )
            rows = src_cur.fetchall()
    finally:
        src_conn.close()

    print(f'Fetched {len(rows)} rows from source ranks')

    dwh_conn = dwh_hook.get_conn()
    try:
        with dwh_conn.cursor() as dwh_cur:
            dwh_cur.execute("TRUNCATE TABLE stg.bonussystem_ranks;")
            dwh_cur.executemany(
                """
                INSERT INTO stg.bonussystem_ranks
                    (id, name, bonus_percent, min_payment_threshold)
                VALUES (%s, %s, %s, %s);
                """,
                rows
            )
        dwh_conn.commit()
    except Exception:
        dwh_conn.rollback()
        raise
    finally:
        dwh_conn.close()

    print(f'Loaded {len(rows)} rows into stg.bonussystem_ranks')


def load_users():
    src_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')

    src_conn = src_hook.get_conn()
    try:
        with src_conn.cursor() as src_cur:
            src_cur.execute("SELECT id, order_user_id FROM users;")
            rows = src_cur.fetchall()
    finally:
        src_conn.close()

    print(f'Fetched {len(rows)} rows from source users')

    dwh_conn = dwh_hook.get_conn()
    try:
        with dwh_conn.cursor() as dwh_cur:
            dwh_cur.execute("TRUNCATE TABLE stg.bonussystem_users;")
            dwh_cur.executemany(
                """
                INSERT INTO stg.bonussystem_users
                    (id, order_user_id)
                VALUES (%s, %s);
                """,
                rows
            )
        dwh_conn.commit()
    except Exception:
        dwh_conn.rollback()
        raise
    finally:
        dwh_conn.close()

    print(f'Loaded {len(rows)} rows into stg.bonussystem_users')


def _extract_last_id(raw_setting):
    """Достаём last_id из workflow_settings (dict / json-строка / число)."""
    if raw_setting is None:
        return 0
    if isinstance(raw_setting, dict):
        return int(raw_setting.get('last_id', raw_setting.get('id', 0)))
    if isinstance(raw_setting, (int, float)):
        return int(raw_setting)
    if isinstance(raw_setting, str):
        try:
            parsed = json.loads(raw_setting)
        except json.JSONDecodeError:
            return 0
        if isinstance(parsed, dict):
            return int(parsed.get('last_id', parsed.get('id', 0)))
        return int(parsed)
    return 0


def load_events():
    src_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')

    # 1. Читаем текущий курсор из stg.srv_wf_settings
    dwh_conn = dwh_hook.get_conn()
    try:
        with dwh_conn.cursor() as dwh_cur:
            dwh_cur.execute(
                """
                SELECT workflow_settings
                  FROM stg.srv_wf_settings
                 WHERE workflow_key = %s
                 ORDER BY id DESC
                 LIMIT 1;
                """,
                (WORKFLOW_KEY,)
            )
            row = dwh_cur.fetchone()
            last_id = _extract_last_id(row[0] if row else None)
    finally:
        dwh_conn.close()

    print(f'Current cursor (last_id) = {last_id}')

    # 2. Читаем новые строки из outbox источника
    src_conn = src_hook.get_conn()
    try:
        with src_conn.cursor() as src_cur:
            src_cur.execute(
                "SELECT * FROM outbox WHERE id > %s ORDER BY id ASC;",
                (last_id,)
            )
            columns = [desc[0] for desc in src_cur.description]
            rows = src_cur.fetchall()
    finally:
        src_conn.close()

    print(f'Fetched {len(rows)} new rows from outbox')

    if not rows:
        print('No new events to load')
        return

    id_idx = columns.index('id')
    max_id = max(r[id_idx] for r in rows)

    # 3 + 4. Вставка в stg.bonussystem_events и обновление курсора — в одной транзакции
    cols_sql = ', '.join(columns)
    placeholders = ', '.join(['%s'] * len(columns))
    insert_sql = (
        f"INSERT INTO stg.bonussystem_events ({cols_sql}) "
        f"VALUES ({placeholders});"
    )
    settings_json = json.dumps({'last_id': max_id})

    dwh_conn = dwh_hook.get_conn()
    try:
        with dwh_conn.cursor() as dwh_cur:
            dwh_cur.executemany(insert_sql, rows)

            dwh_cur.execute(
                """
                UPDATE stg.srv_wf_settings
                   SET workflow_settings = %s::json
                 WHERE workflow_key = %s;
                """,
                (settings_json, WORKFLOW_KEY)
            )
            if dwh_cur.rowcount == 0:
                dwh_cur.execute(
                    """
                    INSERT INTO stg.srv_wf_settings
                        (workflow_key, workflow_settings)
                    VALUES (%s, %s::json);
                    """,
                    (WORKFLOW_KEY, settings_json)
                )

        dwh_conn.commit()
        print(f'Loaded {len(rows)} events, cursor updated to {max_id}')
    except Exception:
        dwh_conn.rollback()
        raise
    finally:
        dwh_conn.close()


default_args = {
    'owner': 'student',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='load_bonus_ranks',
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval='*/15 * * * *',
    catchup=False,
    max_active_runs=1,
) as dag:

    load_ranks_task = PythonOperator(
        task_id='load_ranks',
        python_callable=load_ranks,
    )

    load_users_task = PythonOperator(
        task_id='load_users',
        python_callable=load_users,
    )

    load_events_task = PythonOperator(
        task_id='events_load',
        python_callable=load_events,
    )

    # Справочники и события можно грузить параллельно;
    # если нужна строгая последовательность — замените на:
    # load_ranks_task >> load_users_task >> load_events_task
    [load_ranks_task, load_users_task, load_events_task]