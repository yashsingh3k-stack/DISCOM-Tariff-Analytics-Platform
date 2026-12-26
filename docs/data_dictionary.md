# Data Dictionary & Gold KPI Definitions

## 1. Silver Star Schema (13 Tables | 9,734 Rows)
**Dimensions (3 tables | 2,078 rows)**
| Table | Rows | Primary / Foreign Keys | Key Attributes |
| :--- | :---: | :--- | :--- |
| `silver_dim_state` | 32 | `PK: state_id` | `state_name`, `region`, `state_code` (`ST01`-`ST32`, incl. Chandigarh `ST32`) |
| `silver_dim_discom` | 62 | `PK: discom_id`, `FK: state_id` | `discom_name`, `ownership_type`, `service_rating`, `is_private` (`ST01`-`ST31` only) |
| `silver_dim_consumer_category` | 1,984 | `PK: category_id`, `FK: order_id` | `category_name`, `tariff_slab_rs_kwh`, `cross_subsidy_pct`, `voltage_level` |

**Facts (10 tables | 7,656 rows)**
| Table | Rows | Primary / Foreign Keys | Notes & Derived Fields |
| :--- | :---: | :--- | :--- |
| `silver_fact_tariff_order` | 496 | `PK: order_id`, `FK: discom_id` | `abr_per_unit`, `acos_per_unit`, `abr_acos_gap`, `tod_available`, `order_date` |
| `silver_fact_tod_structure` | 552 | `PK: tod_id`, `FK: order_id` | `184` ToD orders x `3` slots (`Peak`, `Off-Peak`, `Solar`) |
| `silver_fact_discom_financials` | 496 | `PK: financial_id`, `FK: discom_id` | Financials + `net_margin_pct`, `subsidy_dependency_pct` |
| `silver_fact_reform_score` | 496 | `PK: score_id`, `FK: discom_id` | `composite_stress_index`, `tod_score`, `tod_available`, `is_tod_score_consistent` |
| `silver_fact_installed_capacity` | 256 | `PK: capacity_id`, `FK: state_id` | Fuel MW cols + `non_hydro_re_mw`, `renewable_incl_hydro_mw`, `renewable_share_pct` |
| `silver_fact_infrastructure_stats` | 256 | `PK: infra_id`, `FK: state_id` | Grid/meter metrics + `is_substation_yoy_drop` flag |
| `silver_fact_electricity_consumption` | 1,280 | `PK: consumption_id`, `FK: state_id` | `32` states x `8` FYs x `5` sectors (`consumption_mu`) |
| `silver_fact_power_generation` | 1,584 | `PK: generation_id`, `FK: state_id` | `7` fuel sources (`generation_mwh`) |
| `silver_fact_billing_collection_events` | 1,984 | `PK: event_id`, `FK: discom_id` | `event_timestamp` shifted `-16` yrs (`2017-2024`), `collection_efficiency_pct` |
| `silver_fact_peak_demand_events` | 256 | `PK: event_id`, `FK: state_id` | `event_timestamp` shifted `-16` yrs (`2017-2024`), `has_shortage` |

## 2. Gold Analytical Marts (6 Tables | 5,224 Rows)
| Mart | Rows | Grain | Purpose & Derived Columns |
| :--- | :---: | :--- | :--- |
| `gold_discom_financial_performance` | 496 | `(discom_id, financial_year)` | `cost_recovery_ratio_pct`, `is_cost_reflective`, `debt_to_revenue_ratio`, `stress_band`, YoY deltas (`NULL` on `FY17`) |
| `gold_consumer_cross_subsidy_matrix` | 1,984 | `(order_id, category_name)` | `tariff_vs_abr_spread`, `tariff_vs_acos_spread`, `subsidy_role`, `ind_to_agri_tariff_ratio`, `com_to_dom_tariff_ratio`, `max_to_min_tariff_ratio` |
| `gold_tod_adoption_analysis` | 496 | `(discom_id, financial_year)` | Pre-pivoted Peak/Off-Peak/Solar rates & rebates, `peak_to_solar_spread_rs_kwh`, `raw_tod_score`, `effective_tod_score` (`NULL` when `tod_available = false`) |
| `gold_billing_collection_kpis` | 1,984 | `(discom_id, financial_year, consumer_category)` | Unit-agnostic `collection_efficiency_pct`, `uncollected_ratio_pct`, `amount_unit_note` |
| `gold_state_energy_transition` | 256 | `(state_id, financial_year)` | All `32` states (`ST32` `discom_count = 0`), pivoted `gen_mwh_*` (`biomass`, `coal`, `gas`, `hydro`, `nuclear`, `solar`, `wind`) & `cons_mu_*` (`agricultural`, `commercial`, `domestic`, `industrial`, `others`), `re_generation_share_pct`, `smart_meters_per_substation`, `peak_shortage_pct`, `has_nuclear_synthetic_flag` |
| `gold_executive_summary_fy` | 8 | `(financial_year)` | Annual national rollups (`FY17`-`FY24`): ABR/ACoS/gap, `cost_reflective_discom_count`, `tod_adoption_pct`, `avg_effective_tod_score`, `national_re_capacity_share_pct` (ratio of sums incl. hydro), `states_with_peak_shortage` |

## 3. Core KPI Formulas & Synthetic Data Rules
1. **ABR vs. ACoS Tariff Gap (`abr_acos_gap`):** `abr_per_unit - acos_per_unit` (Rs/kWh). `cost_recovery_ratio_pct = round((abr_per_unit / acos_per_unit) * 100, 2)`. `is_cost_reflective = (abr_acos_gap >= 0)`.
2. **Composite Financial Stress Index (`composite_stress_index` & `stress_band`):** Pre-scored `0-100` index from `silver_fact_reform_score`, banded in Gold as `Low` (`< 25`), `Moderate` (`25-44.99`), `High` (`45-64.99`), and `Critical` (`>= 65`).
3. **ToD Adoption & Quality (`tod_adoption_pct`, `effective_tod_score`):** Adoption is the share of DISCOMs with `tod_available = true`. `effective_tod_score` masks `raw_tod_score` to `NULL` whenever `tod_available = false` so synthetic non-zero scores (`312` rows) do not skew averages.
4. **Unit Isolation (`billing_collection_kpis`):** `bill_amount` and `amount_collected` are not on the same currency scale as `revenue_cr`; never subtract `bill_amount` from `revenue_cr`.
5. **Synthetic Nuclear Flag (`has_nuclear_synthetic_flag`):** Flags state-years where `nuclear_mw > 0` in the synthetic dataset.
