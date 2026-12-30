import argparse
from pathlib import Path
import pandas as pd
from src.utils.spark_session import get_spark_session, load_config, stop_spark_session


def resolve_source_path(raw_dir: str, expected_name: str) -> Path:
    base = Path(raw_dir)
    direct = base / expected_name
    if direct.exists():
        return direct
    norm_target = expected_name.lower().replace(" ", "_")
    for item in base.iterdir():
        if item.name.lower().replace(" ", "_") == norm_target:
            return item
    raise FileNotFoundError(f"Source file not found for {expected_name} in {raw_dir}")


def ingest_table(spark, raw_dir: str, target_db: str, table_name: str, source_file: str) -> int:
    src_path = resolve_source_path(raw_dir, source_file)
    if src_path.suffix.lower() == ".xlsx":
        pdf = pd.read_excel(src_path, sheet_name=0, dtype=str)
        df = spark.createDataFrame(pdf)
    else:
        df = spark.read.option("header", "true").option("inferSchema", "false").csv(str(src_path))
    full_table = f"{target_db}.bronze_{table_name}"
    (
        df.write.format("delta").mode("overwrite")
        .option("delta.columnMapping.mode", "name")
        .option("overwriteSchema", "true")
        .saveAsTable(full_table)
    )
    count = spark.table(full_table).count()
    print(f"[BRONZE] {full_table}: {count} rows ingested from {src_path.name}")
    return count


def main():
    parser = argparse.ArgumentParser(description="Bronze layer 1:1 raw ingestion")
    parser.add_argument("--tables", nargs="*", help="Specific table names to ingest (default: all)")
    args = parser.parse_args()
    cfg = load_config()
    env = cfg["environment"]
    raw_dir = cfg[env]["raw_data_dir"]
    target_db = cfg[env]["database"] if env == "local_wsl" else f"{cfg[env]['catalog']}.{cfg[env]['schema']}"
    spark = get_spark_session("DISCOM-Bronze-Ingestion")
    try:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {target_db}")
        all_tables = cfg["tables"]["dimensions"] + cfg["tables"]["facts"]
        selected = [t for t in all_tables if not args.tables or t["name"] in args.tables]
        for tbl in selected:
            ingest_table(spark, raw_dir, target_db, tbl["name"], tbl["source_file"])
    finally:
        stop_spark_session(spark, cfg)


if __name__ == "__main__":
    main()
