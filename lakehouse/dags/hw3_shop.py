from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook


SQL_DIR = Path("/opt/hw3/sql")
TRINO_CONN_ID = "trino_shop"


def run_sql(filename):
    sql = (SQL_DIR / filename).read_text(encoding="utf-8")
    sql = sql.replace("{{ ds }}", get_current_context()["ds"])
    hook = TrinoHook(trino_conn_id=TRINO_CONN_ID)
    hook.run(sql, split_statements=True)


@dag(
    dag_id="hw3_shop",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
)
def hw3_shop():
    @task
    def staging():
        run_sql("staging.sql")

    @task
    def intermediate():
        run_sql("intermediate.sql")

    @task
    def facts():
        run_sql("facts.sql")

    @task
    def dimensions():
        run_sql("dimensions.sql")

    @task
    def check():
        day = get_current_context()["ds"]
        sql = (SQL_DIR / "check_day.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id=TRINO_CONN_ID)
        violations = hook.get_records(sql.replace("{{ ds }}", day).strip().rstrip(";"))
        if violations:
            raise RuntimeError(f"За {day} найдены нарушения: {violations}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
