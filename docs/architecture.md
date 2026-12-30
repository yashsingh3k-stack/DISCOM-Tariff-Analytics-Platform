# System Architecture & Engineering Standards

## 1. Medallion Pipeline Flow
```text
Raw CSVs (13 files | 9,734 rows | FY17-FY24)
  -> Bronze (bronze_*): 13 Delta tables | 9,734 rows (1:1 raw capture)
  -> Silver (silver_*): 13 Delta Star Schema tables | 9,734 rows (3 dims + 10 facts)
  -> Gold   (gold_*):    6 Analytical Marts | 5,224 rows (strict grain, zero fan-out)
  -> Serving (ML / RAG / BI Exports / Interactive Dashboard)
```

- **Bronze (`bronze_*`):** Ingests all 13 source CSV files 1:1 with zero value mutations using Delta Column Mapping (`delta.columnMapping.mode = "name"`).
- **Silver (`silver_*`):** Reads strictly from Bronze Delta tables (`src/silver/build_silver.py`). Trims strings, uppercases `state_code`, casts numeric/boolean/date/timestamp columns explicitly, shifts `billing_collection_events` and `peak_demand_events` timestamps back 16 years (`timestampadd(YEAR, -16, ...)` from `2033-2040` to `2017-2024`, keeping `event_timestamp_raw` for lineage), adds derived metrics and DQ flags (`is_tod_score_consistent`, `is_substation_yoy_drop`), and asserts PK uniqueness/non-nullability plus FK integrity across all 13 tables.
- **Gold (`gold_*`):** Reads strictly from Silver Delta tables (`src/gold/build_gold.py`). Pre-pivots `tod_structure`, `power_generation`, `electricity_consumption`, and state-level DISCOM rollups before joining to prevent fan-out. Enforces composite grain uniqueness, zero `NaN`/`Infinity`, Silver-to-Gold sum reconciliation (`abs(diff) < 0.01`), `ST32` (Chandigarh) preservation via `LEFT JOIN`, and unit isolation on billing collections.

## 2. Advanced Serving Layers (ML, RAG, BI Exports)
- **ML Module (`src/ml/`):** Leak-free regression (`abr_acos_gap`) and classification (`stress_band`) models trained on Gold marts using strict temporal holdout splits (`FY17-FY22` train, `FY23-FY24` test) and GroupKFold, with explicit feature exclusion for target leakage prevention.
- **Local Grounded RAG (`src/rag/`):** 100% offline TF-IDF cosine-similarity retrieval indexing Gold mart compact summaries and documentation, with strict guardrails against scale mixing and refusal/citation handling for edge cases (ST32 Chandigarh, ToD masking).
- **BI Serving & DDL (`src/exports/`, `sql/`):** Automated CSV serving table exports with SHA-256 manifest checksums (`outputs/bi_exports/`), and production-ready Snowflake DDL (`sql/snowflake_serving_ddl.sql`) matching exact Gold mart grain and types.

## 3. Runtime Environments & Pinning
- **Pinned Engine:** `pyspark==3.5.6` and `delta-spark==3.3.3`.
- **Local WSL2 (`environment: local_wsl`):** `src/utils/spark_session.py` strips host `HADOOP_CONF_DIR`, `YARN_CONF_DIR`, and `HIVE_HOME`, guards `spark.stop()` based on environment, and forces `spark.hadoop.fs.defaultFS=file:///`, `spark.ui.enabled=false`, and a `file://` warehouse URI.
- **Databricks (`environment: databricks`):** Reads and writes Unity Catalog tables under `workspace.discom_project`, leaving shared sessions intact.

## 4. Orchestration & Validation
- **Apache Airflow 3.3.2 (`airflow/dags/discom_medallion_dag.py`):** Weekly DAG (`discom_tariff_medallion_pipeline`, `schedule="@weekly"`) chaining `bronze_ingestion >> silver_star_schema >> gold_analytics >> verify_data_quality` using the project `.venv` Python 3.11.11 interpreter.
- **Automated Tests (`pytest -v`):** ~29 comprehensive unit and integration tests covering helpers, Silver integrity, Gold reconciliation, dashboard HTML integrity, ML leakage prevention, and RAG retrieval.
