# Power BI Setup Guide for DISCOM Tariff Analytics Platform

## Overview
This document provides exact DAX formulas and setup instructions for importing the exported BI serving tables from `outputs/bi_exports/` into Power BI.

## 1. Data Import
1. In Power BI Desktop: **Get Data → Text/CSV**
2. Select all 6 CSV files from `outputs/bi_exports/`
3. For each file, ensure:
   - File Origin: UTF-8
   - Delimiter: Comma
   - Data Type Detection: Based on entire dataset (not just first 200 rows)

## 2. Relationships (Model View)
Set up the following relationships (1-to-many from dimension → fact):

| From Table | From Column | To Table | To Column | Cardinality |
|------------|-------------|----------|-----------|-------------|
| GOLD_DISCOM_FINANCIAL_PERFORMANCE | DISCOM_ID | GOLD_CONSUMER_CROSS_SUBSIDY_MATRIX | DISCOM_ID | 1:M |
| GOLD_DISCOM_FINANCIAL_PERFORMANCE | DISCOM_ID | GOLD_TOD_ADOPTION_ANALYSIS | DISCOM_ID | 1:M |
| GOLD_DISCOM_FINANCIAL_PERFORMANCE | DISCOM_ID | GOLD_BILLING_COLLECTION_KPIS | DISCOM_ID | 1:M |
| GOLD_DISCOM_FINANCIAL_PERFORMANCE | FINANCIAL_YEAR | GOLD_EXECUTIVE_SUMMARY_FY | FINANCIAL_YEAR | 1:M |
| GOLD_STATE_ENERGY_TRANSITION | STATE_ID | GOLD_DISCOM_FINANCIAL_PERFORMANCE | STATE_ID | 1:M |

## 3. Exact DAX Formulas

### 3.1 ABR-ACoS Gap (per DISCOM, per FY)
```dax
ABR_ACOS_Gap = 
CALCULATE(
    AVERAGE('GOLD_DISCOM_FINANCIAL_PERFORMANCE'[ABR_ACOS_GAP]),
    ALLSELECTED('GOLD_DISCOM_FINANCIAL_PERFORMANCE')
)
```

### 3.2 ABR-ACoS Gap (National Average, FY24)
```dax
National_ABR_ACOS_Gap_FY24 = 
CALCULATE(
    AVERAGE('GOLD_EXECUTIVE_SUMMARY_FY'[AVG_ABR_ACOS_GAP]),
    'GOLD_EXECUTIVE_SUMMARY_FY'[FINANCIAL_YEAR] = "FY24"
)
```

### 3.3 ToD Adoption %
```dax
ToD_Adoption_Pct = 
CALCULATE(
    AVERAGE('GOLD_EXECUTIVE_SUMMARY_FY'[TOD_ADOPTION_PCT]),
    ALLSELECTED('GOLD_EXECUTIVE_SUMMARY_FY')
)
```

### 3.4 Effective ToD Score (National, FY-level)
```dax
Effective_ToD_Score = 
CALCULATE(
    AVERAGE('GOLD_EXECUTIVE_SUMMARY_FY'[AVG_EFFECTIVE_TOD_SCORE]),
    ALLSELECTED('GOLD_EXECUTIVE_SUMMARY_FY')
)
```

### 3.5 RE Capacity Share (Ratio of Sums — NOT average of ratios!)
```dax
National_RE_Capacity_Share_Pct = 
DIVIDE(
    SUM('GOLD_STATE_ENERGY_TRANSITION'[RENEWABLE_INCL_HYDRO_MW]),
    SUM('GOLD_STATE_ENERGY_TRANSITION'[TOTAL_CAPACITY_MW]),
    0
) * 100
```

⚠️ **CRITICAL**: This is a **ratio of sums** at the state level, NOT an average of state-level percentages. The Gold mart `GOLD_EXECUTIVE_SUMMARY_FY` already computes this correctly as `national_re_capacity_share_pct`. For state-level breakdowns, always use the ratio-of-sums formula above.

### 3.6 Cost-Reflective DISCOMs Count
```dax
Cost_Reflective_Count = 
CALCULATE(
    COUNTROWS('GOLD_DISCOM_FINANCIAL_PERFORMANCE'),
    'GOLD_DISCOM_FINANCIAL_PERFORMANCE'[IS_COST_REFLECTIVE] = TRUE()
)
```

### 3.7 Billing Collection Efficiency (Unit-Agnostic Only)
```dax
Collection_Efficiency_Pct = 
CALCULATE(
    AVERAGE('GOLD_BILLING_COLLECTION_KPIS'[COLLECTION_EFFICIENCY_PCT]),
    ALLSELECTED('GOLD_BILLING_COLLECTION_KPIS')
)
```

⚠️ **BILLING UNIT CAVEAT**: Never use `BILL_AMOUNT` or `AMOUNT_COLLECTED` in calculations with `REVENUE_CR`. They are on different currency scales. The `AMOUNT_UNIT_NOTE` column in the billing table explicitly warns: *"Verify unit scale (~INR thousands); do not mix with revenue_cr"*. Only use `COLLECTION_EFFICIENCY_PCT` (unit-agnostic) for billing analytics.

### 3.8 ST32 Chandigarh Handling
```dax
ST32_Discom_Count = 
CALCULATE(
    MAX('GOLD_STATE_ENERGY_TRANSITION'[DISCOM_COUNT]),
    'GOLD_STATE_ENERGY_TRANSITION'[STATE_ID] = "ST32"
)
-- Returns 0. Always preserved via LEFT JOIN in source pipeline.
```

### 3.9 ToD Masking (Effective ToD Score)
```dax
Effective_ToD_Score_State = 
CALCULATE(
    AVERAGE('GOLD_TOD_ADOPTION_ANALYSIS'[EFFECTIVE_TOD_SCORE]),
    'GOLD_TOD_ADOPTION_ANALYSIS'[TOD_AVAILABLE] = TRUE()
)
```
⚠️ **TO-D MASKING CAVEAT**: `RAW_TOD_SCORE` contains synthetic non-zero values for 312 rows where `TOD_AVAILABLE = FALSE`. Always use `EFFECTIVE_TOD_SCORE` which is NULL for non-ToD rows.

### 3.10 Nuclear Synthetic Flag
```dax
Has_Nuclear_Synthetic = 
CALCULATE(
    MAX('GOLD_STATE_ENERGY_TRANSITION'[HAS_NUCLEAR_SYNTHETIC_FLAG]),
    ALLSELECTED('GOLD_STATE_ENERGY_TRANSITION')
)
-- If TRUE, nuclear capacity/generation for that state-year is synthetic.
-- Always display this flag alongside any nuclear metric.
```

## 4. Recommended Visuals
| Visual | Data Source | Key Fields |
|--------|-------------|------------|
| ABR-ACoS Gap Bar Chart | GOLD_DISCOM_FINANCIAL_PERFORMANCE | DISCOM_NAME, ABR_ACOS_GAP, STATE_CODE |
| ToD Adoption Trend | GOLD_EXECUTIVE_SUMMARY_FY | FINANCIAL_YEAR, TOD_ADOPTION_PCT |
| RE Capacity Share Trend | GOLD_EXECUTIVE_SUMMARY_FY | FINANCIAL_YEAR, NATIONAL_RE_CAPACITY_SHARE_PCT |
| State Generation Mix | GOLD_STATE_ENERGY_TRANSITION | STATE_NAME, GEN_MWH_COAL, GEN_MWH_SOLAR, GEN_MWH_WIND, GEN_MWH_HYDRO, GEN_MWH_NUCLEAR |
| Financial Stress Bubble | GOLD_DISCOM_FINANCIAL_PERFORMANCE | ATC_LOSS_PCT, COMPOSITE_STRESS_INDEX, ACCUMULATED_DEBT_CR (size) |
| Cross-Subsidy Matrix | GOLD_CONSUMER_CROSS_SUBSIDY_MATRIX | CATEGORY_NAME, CROSS_SUBSIDY_PCT, SUBSIDY_ROLE |

## 5. Data Refresh
- The `outputs/bi_exports/` folder is gitignored and regenerated on each pipeline run
- To refresh: re-run `python3 -u -m src.exports.export_bi_tables` and refresh Power BI dataset
- Manifest `manifest.json` contains SHA-256 checksums for integrity verification

## 6. Verification Checklist
After import, verify:
- [ ] All 6 tables loaded with correct row counts (496, 1984, 496, 1984, 256, 8)
- [ ] Relationships match the table above
- [ ] National RE Capacity Share for FY24 = 53.46% (ratio of sums)
- [ ] ST32 Chandigarh has DISCOM_COUNT = 0
- [ ] Billing collection uses only `COLLECTION_EFFICIENCY_PCT`
- [ ] ToD score uses `EFFECTIVE_TOD_SCORE`, not `RAW_TOD_SCORE`
- [ ] Nuclear metrics show `HAS_NUCLEAR_SYNTHETIC_FLAG` = TRUE where applicable