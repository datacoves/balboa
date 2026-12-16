"""Temporary QA DAG for DCV-4248 (failure/retry emails). Will be removed."""

from datetime import datetime, timedelta

from airflow.sdk import dag, task


@dag(
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 1, 1),
    default_args={
        "owner": "qa",
        "email": ["fernando@datacoves.com"],
        "email_on_failure": True,
        "email_on_retry": True,
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["qa"],
)
def qa_dcv4248_fail_email():
    @task.bash
    def fail_task():
        return 'env | grep -E "^AIRFLOW__EMAIL__(FROM_EMAIL|SUBJECT_TEMPLATE|HTML_CONTENT_TEMPLATE)=" ; exit 1'

    fail_task()


qa_dcv4248_fail_email()
