"""
## Temporary QA DAG (DCV-3772)
Runs `dcv-diag` in an Airflow worker. Will be removed after the test.
"""

from datetime import datetime

from airflow.sdk import dag, task


@dag(
    doc_md=__doc__,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["qa"],
)
def qa_dcv3772_dcv_diag():
    @task.bash
    def run_dcv_diag():
        return (
            "set -x; which dcv-diag; dcv-diag --help; "
            "dcv-diag network github.com; dcv-diag disk; dcv-diag pod-info"
        )

    run_dcv_diag()


qa_dcv3772_dcv_diag()
