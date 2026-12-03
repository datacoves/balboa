"""
## Snowflake hook probe
Runs a query through the Snowflake hook and through SQLExecuteQueryOperator with a key-pair connection
"""

import base64

import cryptography
import pendulum
import snowflake.connector
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sdk import BaseHook, dag, task
from cryptography.hazmat.primitives import serialization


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

    @task(retries=0)
    def user_code_reads():
        conn = BaseHook.get_connection("main_key_pair")
        extra = conn.extra_dejson
        value = extra["private_key_content"]

        def raw_pem(v):
            return serialization.load_pem_private_key(v.encode("utf-8"), None)

        def body_lines(v):
            return serialization.load_der_private_key(
                base64.b64decode("".join(v.split("\n")[1:-2])), None
            )

        def b64_pem(v):
            return serialization.load_pem_private_key(base64.b64decode(v), None)

        def stripped_lines(v):
            lines = [ln.strip().strip('"').strip("'") for ln in v.strip().split("\n")]
            return serialization.load_pem_private_key(
                ("\n".join(ln for ln in lines if ln) + "\n").encode(), None
            )

        failed = []
        for name, reader in (
            ("raw_pem", raw_pem),
            ("body_lines", body_lines),
            ("b64_pem", b64_pem),
            ("stripped_lines", stripped_lines),
        ):
            try:
                der = reader(value).private_bytes(
                    serialization.Encoding.DER,
                    serialization.PrivateFormat.PKCS8,
                    serialization.NoEncryption(),
                )
                with snowflake.connector.connect(
                    account=extra["account"],
                    user=conn.login,
                    private_key=der,
                    warehouse=extra.get("warehouse"),
                    role=extra.get("role"),
                ) as sf:
                    print(
                        "reader",
                        name,
                        "ok",
                        sf.cursor().execute("select current_user()").fetchone(),
                    )
            except Exception as e:
                print("reader", name, "FAILED", type(e).__name__, e)
                failed.append(name)
        print("cryptography", cryptography.__version__, "failed", failed)
        if failed:
            raise RuntimeError("readers failed: %s" % failed)

    hook_query() >> sql_query >> user_code_reads()


probe_0427_snowflake_hook()
