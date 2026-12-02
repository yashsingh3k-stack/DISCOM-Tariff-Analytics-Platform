from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator

    with DAG(
        dag_id="discom_tariff_medallion_pipeline",
        default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)},
        schedule_interval="@weekly",
        start_date=datetime(2026, 12, 1),
        catchup=False,
        tags=["discom", "medallion", "pyspark"],
    ) as dag:
        bronze = BashOperator(task_id="bronze_ingestion", bash_command="python3 -m src.bronze.ingest_core_facts")
        silver = BashOperator(task_id="silver_star_schema", bash_command="python3 -m src.silver.build_dimensions && python3 -m src.silver.build_facts")
        gold = BashOperator(task_id="gold_analytics", bash_command="python3 -m src.gold.abr_acos_gap && python3 -m src.gold.financial_stress_index")
        bronze >> silver >> gold
except ImportError:
    pass
