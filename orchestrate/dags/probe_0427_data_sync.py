"""
## Key-pair data sync probe
Copies the Airflow Database to Snowflake with the key-pair data sync operator, rewriting the source URL to the
psycopg2 driver before the task runs
"""

import os

from airflow.decorators import dag
from operators.datacoves.data_sync import DatacovesDataSyncOperatorSnowflake
from orchestrate.utils import datacoves_utils


class ProbeDataSyncOperator(DatacovesDataSyncOperatorSnowflake):
    def pre_execute(self, context):
        url = os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
        if url.startswith("postgresql://"):
            os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = (
                "postgresql+psycopg2://" + url[len("postgresql://") :]
            )


@dag(
    doc_md=__doc__,
    catchup=False,
    default_args=datacoves_utils.set_default_args(
        owner="Bruno", owner_email="bruno@example.com"
    ),
    description="Sample DAG to synchronize the Airflow database using key-pair authentication",
    schedule=None,
    is_paused_upon_creation=True,
    tags=["extract_and_load", "version_7"],
)
def probe_0427_data_sync():
    ProbeDataSyncOperator(
        destination_schema="ng_airflow_dev",
        connection_id="main_load_keypair",
    )


probe_0427_data_sync()
