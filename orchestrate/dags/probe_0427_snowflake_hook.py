"""
## Snowflake hook probe
Runs a query through the Snowflake hook and through SQLExecuteQueryOperator with a key-pair connection
"""

import pendulum
from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


@dag(
    doc_md=__doc__,
    catchup=False,
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1),
    tags=["probe"],
)
def probe_0427_snowflake_hook():

    @task(retries=0)
    def hook_query():
        row = SnowflakeHook(snowflake_conn_id="main_key_pair").get_first(
            "select current_user(), current_role()"
        )
        print("hook result", row)
        return list(row)

    sql_query = SQLExecuteQueryOperator(
        task_id="sql_query",
        conn_id="main_key_pair",
        sql="select current_user(), current_warehouse()",
        retries=0,
    )

    hook_query() >> sql_query


probe_0427_snowflake_hook()
