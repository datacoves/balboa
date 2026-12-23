"""Temporary QA DAG: Airflow 2 data-sync into its own schema."""
from airflow.decorators import dag, task
from orchestrate.utils import datacoves_utils


@dag(
    doc_md=__doc__,
    catchup=False,
    default_args=datacoves_utils.set_default_args(
        owner="Fernando", owner_email="fernando@example.com"
    ),
    description="Temporary QA DAG, will be removed",
    schedule=None,
    tags=["qa"],
)
def qa_data_sync_af2():
    @task.datacoves_airflow_db_sync(
        db_type="snowflake",
        destination_schema="qa_datasync_af2",
        connection_id="main_key_pair",
    )
    def sync_airflow_db():
        pass

    sync_airflow_db()


qa_data_sync_af2()
