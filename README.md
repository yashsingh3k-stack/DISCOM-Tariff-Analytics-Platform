# DISCOM Tariff Analytics Platform

An end-to-end Big Data engineering and analytics lakehouse platform built with **Apache Spark (PySpark)**, **Spark SQL**, **Delta Lake**, and **Apache Airflow** to evaluate the financial health, cost-recovery performance, and dynamic pricing adoption of Indian state power distribution companies (DISCOMs).

## 1. Project Objectives
Consolidates 12 multi-source Indian power-sector datasets (~1.37 million records) into a unified analytical warehouse to answer five core questions:
1. **Cost-Recovery Gap (`ABR vs. ACoS`):** Which states and DISCOMs price electricity below their actual Average Cost of Supply?
2. **Financial Stress Benchmarking:** Which utilities remain solvent versus burdened by accumulated debt and high AT&C losses?
3. **Time-of-Day (ToD) Pricing Signals:** How widely is dynamic ToD tariff structuring adopted, and how strong is the price differential to shift peak load?
4. **Renewable Energy Alignment:** Does tariff reform correlate with higher renewable generation capacity across Indian states?
5. **Composite Financial Stress Index:** What is each DISCOM's overall financial risk profile across debt, loss, revenue, and subsidy metrics?

## 2. Technology Stack
| Layer | Technology | Role in Architecture |
| :--- | :--- | :--- |
| **Lakehouse Storage** | Delta Lake (Bronze / Silver / Gold) | ACID-compliant, versioned storage across raw, conformed, and analytical layers |
| **Distributed Compute** | Apache Spark (PySpark), Spark SQL | ETL transformations, star-schema joins, and large-scale aggregations |
| **Ingestion Helper** | Python (`pandas`, `openpyxl`) | Excel (`.xlsx`) ingestion and conversion to Spark DataFrames on Serverless compute |
| **Platform & Catalog** | Databricks (Unity Catalog) & WSL2 Spark | Managed Volumes, `workspace.discom_project` catalog, and local development runtime |
| **Orchestration** | Apache Airflow | Automated scheduling for end-to-end `Bronze -> Silver -> Gold` pipeline runs |
| **Visualization** | Plotly & Power BI | Interactive dashboards for the Financial Stress Index, ABR-ACoS gap, and ToD scores |
| **Future Serving Scope** | Snowflake | Exposing Gold-layer analytical tables to enterprise BI and SQL consumers |

## 3. Medallion Architecture & Data Flow
```text
Raw CSV & Excel Files (12 Datasets | ~1.37M Rows)
  -> BRONZE LAYER (bronze_*): 1:1 raw capture + Delta Column Mapping
  -> SILVER LAYER (silver_*): Conformed Star Schema (3 Dimensions + 9 Facts)
  -> GOLD LAYER (gold_*): ABR-ACoS Gap, Financial Stress Index, ToD Score, Renewables
```

## 4. Dataset Inventory & Star Schema
| Dataset | Rows | Silver Table | Role & Keys |
| :--- | :---: | :--- | :--- |
| `State_Region.csv` | 35 | `silver_state_region` | Dimension (`PK: state_id`) |
| `DISCOM.xlsx` | 62 | `silver_discom` | Dimension (`PK: discom_id`, `FK: state_id`) |
| `Consumer_Category.csv` | 2,896 | `silver_consumer_category` | Dimension (`PK: category_id`, `FK: order_id`) |
| `Tariff_Orders.xlsx` | 637 | `silver_tariff_orders` | Fact (`PK: order_id`, `FK: discom_id`) |
| `DISCOM_Financials.xlsx` | 683 | `silver_discom_financials` | Fact (`FK: discom_id`) |
| `Reform_Score.csv` | 262 | `silver_reform_score` | Fact (`FK: discom_id`) |
| `TOD_STRUCTURE_dataset.csv` | 1,909 | `silver_tod_structure` | Fact (`FK: discom_id, order_id`) |
| `Installed_Capacity.csv` | 39 | `silver_installed_capacity` | Fact (`FK: state_id`) |
| `Electricity_Consumption.xlsx` | 4,469 | `silver_electricity_consumption` | Fact (`FK: state_id`) |
| `Electricity_Generation.csv` | 14,169 | `silver_electricity_generation` | Fact (`FK: state_id`) |
| `DISCOM_Billing_Collections.csv` | 348,001 | `silver_billing_collections` | Fact (`FK: discom_id`) |
| `Huge_Grid_Peak_Demand_Events.csv` | 1,000,001 | `silver_grid_peak_demand_events` | Fact (`FK: state_id`) |

## 5. Pipeline Build Status
- [x] **Bronze Layer (6/12 Complete):** `bronze_state_region`, `bronze_discom`, `bronze_consumer_category`, `bronze_installed_capacity`, `bronze_discom_financials`, `bronze_tod_structure`
- [ ] **Bronze Layer (Remaining 6):** `bronze_tariff_orders`, `bronze_reform_score`, `bronze_electricity_consumption`, `bronze_electricity_generation`, `bronze_discom_billing_collections`, `bronze_grid_peak_demand_events`
- [ ] **Silver Layer:** Conformed star schema (3 Dimensions + 9 Facts) with referential integrity checks
- [ ] **Gold Layer:** ABR-ACoS Gap, Financial Stress Index, ToD Adoption Score, Renewable Correlation
- [ ] **Orchestration & Visualization:** Apache Airflow DAG & Plotly / Power BI dashboards
