"""Test DAG: Airflow's built-in failure/retry email.

The only task always fails. With retries=1 it sends two emails through the
environment's SMTP integration: "will retry" after the first try and
"failed" after the second. On the local cluster both land in Mailpit
(https://mailpit.datacoveslocal.com).
"""

from datetime import timedelta

try:
    # Airflow 3
    from airflow.sdk import dag, task
except ImportError:
    # Airflow 2
    from airflow.decorators import dag, task

from pendulum import datetime


@dag(
    catchup=False,
    default_args={
        "start_date": datetime(2024, 1, 1),
        "owner": "e2e",
        "email": ["failures@datacoveslocal.com"],
        "email_on_failure": True,
        "email_on_retry": True,
        "retries": 1,
        "retry_delay": timedelta(seconds=10),
    },
    tags=["smtp"],
    description="Fail on purpose to test the failure/retry email",
    schedule=None,
)
def failure_email_test():

    @task
    def always_fails():
        raise RuntimeError("<b>failure email e2e</b>")

    always_fails()


dag = failure_email_test()
