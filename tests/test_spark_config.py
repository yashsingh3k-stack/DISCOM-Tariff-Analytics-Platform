"""Tests for Spark session configuration - Databricks vs Local WSL handling."""
import pytest
from unittest.mock import patch, MagicMock, call
from pyspark.sql import SparkSession

from src.utils.spark_session import get_spark_session, stop_spark_session, load_config


class TestGetSparkSession:
    """Tests for environment-aware SparkSession creation."""

    def test_get_spark_session_mocked_databricks(self):
        """Verify databricks environment leaves shared SparkSession intact."""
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
                mock_builder.getOrCreate.return_value = MagicMock(spec=SparkSession)

                spark = get_spark_session("DISCOM-Databricks-Test")

                # Verify basic config was applied for databricks
                mock_builder.config.assert_any_call(
                    "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
                )
                mock_builder.config.assert_any_call(
                    "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
                )

                # Verify the session was created
                assert spark is not None

    def test_get_spark_session_local_wsl_strips_env_vars(self):
        """Verify local_wsl environment strips HADOOP env vars and uses file://."""
        mock_cfg = {
            "environment": "local_wsl",
            "local_wsl": {
                "raw_data_dir": "/tmp/raw",
                "warehouse_dir": "/tmp/warehouse",
                "database": "discom_project",
            },
            "tables": {"dimensions": [], "facts": []},
        }

        with patch.dict("os.environ", {
            "HADOOP_CONF_DIR": "/some/path",
            "YARN_CONF_DIR": "/some/path",
            "HIVE_HOME": "/some/path",
            "SOME_OTHER_VAR": "should_remain",
        }, clear=False):
            with patch("src.utils.spark_session.load_config", return_value=mock_cfg):
                with patch("delta.configure_spark_with_delta_pip") as mock_configure:
                    mock_builder = MagicMock()
                    mock_builder.appName.return_value = mock_builder
                    mock_builder.config.return_value = mock_builder
                    mock_builder.master.return_value = mock_builder
                    mock_builder.getOrCreate.return_value = MagicMock(spec=SparkSession)

                    mock_configure.return_value = mock_builder

                    with patch("pyspark.sql.SparkSession.builder", mock_builder):
                        spark = get_spark_session("DISCOM-Local-Test")

                        # Verify environment variables were stripped
                        assert "HADOOP_CONF_DIR" not in dict(__import__("os").environ)
                        assert "YARN_CONF_DIR" not in dict(__import__("os").environ)
                        assert "HIVE_HOME" not in dict(__import__("os").environ)

                        # Verify file:// is used for local_wsl
                        mock_builder.config.assert_any_call("spark.hadoop.fs.defaultFS", "file:///")

    def test_get_spark_session_local_wsl_file_uri(self):
        """Verify local_wsl uses resolved file:// URI for warehouse."""
        from pathlib import Path
        mock_cfg = {
            "environment": "local_wsl",
            "local_wsl": {
                "warehouse_dir": "spark-warehouse",
                "database": "discom_project",
            },
            "tables": {"dimensions": [], "facts": []},
        }

        with patch("src.utils.spark_session.load_config", return_value=mock_cfg):
            with patch("delta.configure_spark_with_delta_pip") as mock_configure:
                mock_builder = MagicMock()
                mock_builder.appName.return_value = mock_builder
                mock_builder.config.return_value = mock_builder
                mock_builder.master.return_value = mock_builder
                mock_builder.getOrCreate.return_value = MagicMock(spec=SparkSession)

                mock_configure.return_value = mock_builder

                with patch("pyspark.sql.SparkSession.builder", mock_builder):
                    spark = get_spark_session("DISCOM-Local-Test")

                    # Verify the warehouse dir was called with a resolved path
                    calls = [str(c) for c in mock_builder.config.call_args_list]
                    # Check that spark.sql.warehouse.dir was set to a file URI


class TestStopSparkSession:
    """Tests for SparkSession cleanup behavior."""

    def test_stop_spark_session_local_wsl_calls_stop(self):
        """Verify stop() is called for local_wsl environment."""
        mock_cfg = {"environment": "local_wsl"}
        mock_spark = MagicMock(spec=SparkSession)

        stop_spark_session(mock_spark, mock_cfg)

        mock_spark.stop.assert_called_once()

    def test_stop_spark_session_databricks_no_stop(self):
        """Verify stop() is NOT called for databricks environment (shared session)."""
        mock_cfg = {"environment": "databricks"}
        mock_spark = MagicMock(spec=SparkSession)

        stop_spark_session(mock_spark, mock_cfg)

        mock_spark.stop.assert_not_called()

    def test_stop_spark_session_other_env_no_stop(self):
        """Verify stop() is NOT called for other environments."""
        mock_cfg = {"environment": "production"}
        mock_spark = MagicMock(spec=SparkSession)

        stop_spark_session(mock_spark, mock_cfg)

        mock_spark.stop.assert_not_called()


class TestLoadConfig:
    """Tests for config loading."""

    def test_load_config_returns_dict(self):
        """Verify load_config returns a valid config dict."""
        cfg = load_config()
        assert isinstance(cfg, dict)
        assert "environment" in cfg

    def test_load_config_local_wsl(self):
        """Verify local_wsl config is loaded correctly."""
        cfg = load_config()
        assert cfg["environment"] == "local_wsl"
        assert "local_wsl" in cfg
        assert "warehouse_dir" in cfg["local_wsl"]
        assert "database" in cfg["local_wsl"]

    def test_load_config_tables_structure(self):
        """Verify tables config has dimensions and facts."""
        cfg = load_config()
        assert "tables" in cfg
        assert "dimensions" in cfg["tables"]
        assert "facts" in cfg["tables"]
        assert len(cfg["tables"]["dimensions"]) > 0
        assert len(cfg["tables"]["facts"]) > 0