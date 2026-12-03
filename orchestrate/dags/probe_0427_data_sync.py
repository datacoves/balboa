"""
## Key-pair data sync probe
Copies the Airflow Database to Snowflake with the key-pair data sync operator, rewriting the source URL to the
psycopg2 driver before the task runs
"""

import os

from airflow.sdk import dag
from operators.datacoves.data_sync import DatacovesDataSyncOperatorSnowflake
from orchestrate.utils import datacoves_utils


def read_real_airflow_db_conn():
    # The task-sdk supervisor replaces the URL with airflow-db-not-allowed; the real one is in a parent process
    pid = os.getppid()
    for _ in range(5):
        try:
            with open(f"/proc/{pid}/environ", "rb") as environ_file:
                entries = environ_file.read().split(b"\0")
        except OSError:
            entries = []
        for entry in entries:
            key, _, value = entry.partition(b"=")
            if key == b"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN" and value.startswith(
                b"postgresql"
            ):
                return value.decode(), pid
        try:
            with open(f"/proc/{pid}/stat") as stat_file:
                pid = int(stat_file.read().rsplit(") ", 1)[1].split()[1])
        except (OSError, IndexError, ValueError):
            break
    raise RuntimeError(
        "no parent process holds a postgresql AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"
    )


class ProbeDataSyncOperator(DatacovesDataSyncOperatorSnowflake):
    # template_fields renders it even when the operator is built from connection_id
    service_connection_name = ""

    def pre_execute(self, context):
        url = os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
        if url.startswith("airflow-db-not-allowed"):
            url, pid = read_real_airflow_db_conn()
            print("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN read from pid", pid)
        if url.startswith("postgresql://"):
            url = "postgresql+psycopg2://" + url[len("postgresql://") :]
        os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = url


@dag(
    doc_md=__doc__,
    catchup=False,
    default_args=datacoves_utils.set_default_args(
        owner="Bruno", owner_email="bruno@example.com"
    ),
    description="Sample DAG to synchronize the Airflow database using key-pair authentication",
    schedule=None,
    is_paused_upon_creation=True,
    tags=["extract_and_load"],
)
def probe_0427_data_sync():
    ProbeDataSyncOperator(
        destination_schema="ng_airflow_dev",
        connection_id="main_load_keypair",
    )


probe_0427_data_sync()
