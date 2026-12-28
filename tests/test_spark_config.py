import pytest
from unittest.mock import patch, MagicMock
from src.utils.spark_session import get_spark_session

def test_get_spark_session_mocked_databricks():
    # Mock pipeline_config.yaml to return databricks environment
    mock_cfg = {
        "environment": "databricks",
        "databricks": {
            "catalog": "workspace",
            "schema": "discom_project",
        }
    }
    with patch("src.utils.spark_session.load_config", return_value=mock_cfg):
        with patch("pyspark.sql.SparkSession.builder") as mock_builder:
            mock_builder.appName.return_value = mock_builder
            mock_builder.config.return_value = mock_builder
            mock_builder.getOrCreate.return_value = MagicMock()

            get_spark_session()

            # Verify databricks config was applied
            mock_builder.config.assert_any_call("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
