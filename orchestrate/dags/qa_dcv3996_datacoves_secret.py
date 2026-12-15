"""
## Temporary QA DAG (DCV-3996)
Reads a `datacoves-` variable through the Datacoves secrets backend. Will be removed after the test.
"""

from datetime import datetime

from airflow.sdk import Variable, dag, task


@dag(
    doc_md=__doc__,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["qa"],
)
def qa_dcv3996_datacoves_secret():
    @task
    def read_with_variable_get():
        value = Variable.get("datacoves-qa-dcv3996", default=None)
        print(f"Variable.get value: {value!r}")
        if value != "qa-ok-3996":
            raise ValueError("unexpected value")

    @task.bash(env={"QA_VALUE": "{{ var.value['datacoves-qa-dcv3996'] }}"})
    def read_with_template():
        return 'echo "template value: $QA_VALUE"; test "$QA_VALUE" = "qa-ok-3996"'

    read_with_variable_get() >> read_with_template()


qa_dcv3996_datacoves_secret()
