import os
from pathlib import Path
import yaml
from pyspark.sql import SparkSession


def load_config(config_path: str = "config/pipeline_config.yaml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def get_spark_session(app_name: str = "DISCOM-Tariff-Analytics") -> SparkSession:
    cfg = load_config()
    if cfg.get("environment") == "local_wsl":
        for var in ("HADOOP_CONF_DIR", "YARN_CONF_DIR", "HIVE_HOME"):
            os.environ.pop(var, None)
        from delta import configure_spark_with_delta_pip
        wh_uri = Path(cfg["local_wsl"]["warehouse_dir"]).resolve().as_uri()
        builder = (
            SparkSession.builder.appName(app_name).master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .config("spark.sql.warehouse.dir", wh_uri)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        return configure_spark_with_delta_pip(builder).getOrCreate()
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def stop_spark_session(spark: SparkSession, cfg: dict):
    if cfg.get("environment") == "local_wsl":
        spark.stop()

