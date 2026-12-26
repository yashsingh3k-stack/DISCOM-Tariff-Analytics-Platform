from datetime import datetime, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
VENV_PYTHON = REPO_ROOT / ".venv" / "bin" / "python3"
PYTHON_BIN = str(VENV_PYTHON if VENV_PYTHON.exists() else "python3")

try:
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    DAG = None

if DAG is not None:
    def _py_cmd(module_cmd: str) -> str:
        return (
            "set -euo pipefail\n"
            f'export PYSPARK_PYTHON="{PYTHON_BIN}"\n'
            f'export PYSPARK_DRIVER_PYTHON="{PYTHON_BIN}"\n'
            "export SPARK_LOCAL_IP=127.0.0.1\n"
            f'"{PYTHON_BIN}" -u {module_cmd}'
        )

    with DAG(
        dag_id="discom_tariff_medallion_pipeline",
        default_args={
            "owner": "data-engineering",
            "retries": 1,
            "retry_delay": timedelta(minutes=5),
        },
        description="Weekly Bronze -> Silver -> Gold Delta Lake pipeline and DQ validation for DISCOM tariff analytics.",
        schedule="@weekly",
        start_date=datetime(2026, 12, 1),
        catchup=False,
        max_active_runs=1,
        tags=["discom", "medallion", "pyspark", "delta"],
    ) as dag:
        bronze = BashOperator(
            task_id="bronze_ingestion",
            cwd=str(REPO_ROOT),
            bash_command=_py_cmd("-m src.bronze.ingest_bronze"),
        )
        silver = BashOperator(
            task_id="silver_star_schema",
            cwd=str(REPO_ROOT),
            bash_command=_py_cmd("-m src.silver.build_silver"),
        )
        gold = BashOperator(
            task_id="gold_analytics",
            cwd=str(REPO_ROOT),
            bash_command=_py_cmd("-m src.gold.build_gold"),
        )
        dq_tests = BashOperator(
            task_id="verify_data_quality",
            cwd=str(REPO_ROOT),
            bash_command=_py_cmd("-m pytest -v"),
        )

        bronze >> silver >> gold >> dq_tests
