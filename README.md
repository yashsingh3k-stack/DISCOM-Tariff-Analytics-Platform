# DISCOM Tariff Analytics Platform

An end-to-end Big Data engineering lakehouse built with **Apache Spark (PySpark 3.5.6)**, **Delta Lake 3.3.3**, and **Apache Airflow** to evaluate cost-recovery gaps, financial stress, Time-of-Day (ToD) pricing adoption, and energy transition trends across Indian power distribution companies (DISCOMs) for **FY17–FY24**.

## 1. Medallion Architecture & Verified Counts
```text
Raw CSV Files (13 Datasets | 9,734 Rows | FY17-FY24)
  -> BRONZE (bronze_*): 13 Delta tables | 9,734 rows (1:1 raw capture, Delta Column Mapping)
  -> SILVER (silver_*): 13 Delta Star Schema tables | 9,734 rows (3 Dims = 2,078 + 10 Facts = 7,656)
  -> GOLD   (gold_*):    6 Analytical Marts | 5,224 rows (strict grain, zero fan-out)
```

| Layer | Table / Mart | Rows | Grain / Keys |
| :--- | :--- | :---: | :--- |
| Silver Dim | `silver_dim_state` | 32 | `PK: state_id` (`ST01`–`ST32`, incl. Chandigarh `ST32`) |
| Silver Dim | `silver_dim_discom` | 62 | `PK: discom_id`, `FK: state_id` (`ST01`–`ST31`) |
| Silver Dim | `silver_dim_consumer_category` | 1,984 | `PK: category_id`, `FK: order_id` |
| Silver Fact | `silver_fact_tariff_order` | 496 | `PK: order_id`, `FK: discom_id` |
| Silver Fact | `silver_fact_tod_structure` | 552 | `PK: tod_id`, `FK: order_id` (`184 × 3` slots) |
| Silver Fact | `silver_fact_discom_financials` | 496 | `PK: financial_id`, `FK: discom_id` |
| Silver Fact | `silver_fact_reform_score` | 496 | `PK: score_id`, `FK: discom_id` |
| Silver Fact | `silver_fact_installed_capacity` | 256 | `PK: capacity_id`, `FK: state_id` |
| Silver Fact | `silver_fact_infrastructure_stats` | 256 | `PK: infra_id`, `FK: state_id` |
| Silver Fact | `silver_fact_electricity_consumption` | 1,280 | `PK: consumption_id`, `FK: state_id` |
| Silver Fact | `silver_fact_power_generation` | 1,584 | `PK: generation_id`, `FK: state_id` |
| Silver Fact | `silver_fact_billing_collection_events` | 1,984 | `PK: event_id`, `FK: discom_id` |
| Silver Fact | `silver_fact_peak_demand_events` | 256 | `PK: event_id`, `FK: state_id` |
| Gold Mart | `gold_discom_financial_performance` | 496 | `(discom_id, financial_year)` |
| Gold Mart | `gold_consumer_cross_subsidy_matrix` | 1,984 | `(order_id, category_name)` |
| Gold Mart | `gold_tod_adoption_analysis` | 496 | `(discom_id, financial_year)` |
| Gold Mart | `gold_billing_collection_kpis` | 1,984 | `(discom_id, financial_year, consumer_category)` |
| Gold Mart | `gold_state_energy_transition` | 256 | `(state_id, financial_year)` |
| Gold Mart | `gold_executive_summary_fy` | 8 | `(financial_year)` |

## 2. Headline Findings (FY17–FY24, `gold_executive_summary_fy`)
- **ABR–ACoS Gap:** Average ABR rose `6.07` → `7.13` (`+17.46%`) and ACoS rose `6.58` → `7.60` (`+15.50%`), leaving the mean gap negative (`-0.51` to `-0.47`). Only **2 orders** are cost-reflective (`TO0248` and `TO0480` in FY24).
- **ToD Adoption:** `29.03%` (FY17) → `66.13%` peak (FY23) → `50.00%` (FY24); effective ToD score (excluding non-ToD rows) rose `34.50` → `86.24`.
- **Renewable Capacity Share (incl. Hydro):** `45.73%` (FY17) → `53.46%` (FY24), `+7.73 pp`.

## 3. Data Quality & Synthetic Dataset Notes
- **Timestamp +16-year shift fixed:** `billing_collection_events` and `peak_demand_events` raw timestamps (`2033–2040`) are shifted back 16 years to `2017–2024` in Silver (`event_timestamp_raw` retained for lineage).
- **`ST32` (Chandigarh):** Present in `dim_state` and state facts, absent from `dim_discom` — handled via `LEFT JOIN` (`discom_count = 0`).
- **ToD score consistency:** All 312 `tod_available = false` rows retain synthetic non-zero `tod_score` values (`is_tod_score_consistent` flag in Silver; masked to `NULL` as `effective_tod_score` in Gold).
- **Substation YoY drops:** Synthetic YoY drops are flagged via `is_substation_yoy_drop` rather than dropped.
- **Billing scale isolation:** `billing_collection_events.bill_amount` is scaled differently from `revenue_cr`; KPIs use unit-agnostic `collection_efficiency_pct` (`amount_unit_note` attached).
- **Synthetic nuclear rows:** `has_nuclear_synthetic_flag` marks states with synthetic nuclear capacity/generation in `gold_state_energy_transition`.

## 4. Pipeline Commands & Testing
```bash
# Generate Medallion Delta tables
python3 -u -m src.bronze.ingest_bronze
python3 -u -m src.silver.build_silver
python3 -u -m src.gold.build_gold

# Build interactive dashboard (CDN default, --offline for bundled Plotly.js)
python3 -u -m dashboards.plotly_kpi_dashboard
python3 -u -m dashboards.plotly_kpi_dashboard --offline --output dashboards/discom_kpi_dashboard_offline.html

# Run all tests
pytest -v

# BI Export (optional serving tables for external BI tools)
python3 -u -m src.exports.export_bi_tables

# ML Pipeline (Linear Regression + Logistic Regression)
python3 -u -m src.ml.train_models

# Build RAG index for local Q&A
python3 -u -m src.rag.build_index
python3 -u -m src.rag.assistant "What is the national RE capacity share in FY24?"
```
- **Local WSL2:** Isolates Spark from host `HADOOP_CONF_DIR`/`HIVE_HOME` (`fs.defaultFS=file:///`, `spark.ui.enabled=false`, pinned `pyspark==3.5.6` + `delta-spark==3.3.3`).
- **Databricks:** Switch `environment: databricks` in `config/pipeline_config.yaml` to target Unity Catalog (`workspace.discom_project`).

## 5. Build Status
- [x] **Bronze Layer (13/13):** 9,734 rows in Delta Lake (`spark-warehouse/discom_project.db/`)
- [x] **Silver Layer (13/13):** Star Schema, DQ flags, PK/FK checks (`6` Silver tests + `1` helper test passing)
- [x] **Gold Layer (6/6):** Reconciled marts, 5,224 rows (`6` Gold tests passing)
- [x] **Airflow 3.3.2 Orchestration:** `discom_medallion_dag.py` validated (`@weekly`, `.venv` Python 3.11.11, `pytest` gate)
- [x] **Interactive Dashboards:** `dashboards/plotly_kpi_dashboard.py` -> `dashboards/discom_kpi_dashboard.html` (7 charts across 6 Gold marts)
- [x] **Databricks Unity Catalog DDL:** `sql/databricks_unity_catalog_setup.sql` and `sql/snowflake_serving_ddl.sql`
- [x] **Local Grounded RAG:** `src/rag/` module with TF-IDF retrieval, offline by design
- [x] **ML Pipeline:** `src/ml/train_models.py` with strict leakage prevention, temporal + Group splits
- [x] **Tests:** 54 tests passing (Silver: 6, Gold: 6, Dashboard: 12, ML: 5, Spark Config: 9, RAG: 15, Cleaning Helpers: 1)
