-- =====================================================================
-- DISCOM Tariff Analytics Platform - Snowflake Serving DDL
-- =====================================================================
-- READY-TO-RUN once Snowflake credentials exist. These statements
-- reference the EXACT verified Gold mart column names and types from
-- the local Delta warehouse (spark-warehouse/discom_project.db/).
-- Generated programmatically from actual Delta table schemas.
--
-- Verified row counts (local build):
--   gold_discom_financial_performance        496
--   gold_consumer_cross_subsidy_matrix     1,984
--   gold_tod_adoption_analysis               496
--   gold_billing_collection_kpis           1,984
--   gold_state_energy_transition             256
--   gold_executive_summary_fy                  8
-- =====================================================================

CREATE DATABASE IF NOT EXISTS DISCOM_ANALYTICS;
CREATE SCHEMA IF NOT EXISTS DISCOM_ANALYTICS.SERVING;
USE SCHEMA DISCOM_ANALYTICS.SERVING;

-- ---------------------------------------------------------------------
-- 1. gold_discom_financial_performance (496 rows)
--    Grain: (discom_id, financial_year)
--    Columns in exact order from Delta table
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS DISCOM_ANALYTICS.SERVING.GOLD_DISCOM_FINANCIAL_PERFORMANCE (
    STATE_ID                       VARCHAR(16),
    DISCOM_ID                      VARCHAR(16),
    FINANCIAL_YEAR                 VARCHAR(8),
    ORDER_ID                       VARCHAR(16),
    ABR_PER_UNIT                   FLOAT,
    ACOS_PER_UNIT                  FLOAT,
    ABR_ACOS_GAP                   FLOAT,
    FIXED_CHARGE_RS_KW             FLOAT,
    VARIABLE_CHARGE_RS_KWH         FLOAT,
    FIXED_COST_RECOVERY_PCT        FLOAT,
    TOD_AVAILABLE                  BOOLEAN,
    ORDER_DATE                     DATE,
    REVENUE_CR                     FLOAT,
    EXPENSES_CR                    FLOAT,
    SUBSIDY_RECEIVED_CR            FLOAT,
    ACCUMULATED_DEBT_CR            FLOAT,
    ATC_LOSS_PCT                   FLOAT,
    PROFIT_LOSS_CR                 FLOAT,
    NET_MARGIN_PCT                 FLOAT,
    SUBSIDY_DEPENDENCY_PCT         FLOAT,
    ABR_ACOS_SCORE                 FLOAT,
    FIXED_COST_SCORE               FLOAT,
    TOD_SCORE                      FLOAT,          -- RAW; synthetic when TOD_AVAILABLE=FALSE
    TD_LOSS_SCORE                  FLOAT,
    COMPOSITE_STRESS_INDEX         FLOAT,
    RE_READINESS_SCORE             FLOAT,
    IS_TOD_SCORE_CONSISTENT        BOOLEAN,
    DISCOM_NAME                    VARCHAR(256),
    OWNERSHIP_TYPE                 VARCHAR(32),
    SERVICE_RATING                 VARCHAR(32),
    IS_PRIVATE                     BOOLEAN,
    STATE_NAME                     VARCHAR(128),
    REGION                         VARCHAR(64),
    STATE_CODE                     VARCHAR(8),
    COST_RECOVERY_RATIO_PCT        FLOAT,
    IS_COST_REFLECTIVE             BOOLEAN,
    DEBT_TO_REVENUE_RATIO          FLOAT,
    STRESS_BAND                    VARCHAR(16),
    ABR_ACOS_GAP_YOY_DELTA         FLOAT,
    ATC_LOSS_YOY_DELTA             FLOAT,
    PROFIT_LOSS_YOY_DELTA          FLOAT,
    DEBT_YOY_DELTA                 FLOAT,
    CONSTRAINT PK_GOLD_FIN PRIMARY KEY (DISCOM_ID, FINANCIAL_YEAR)
);

-- ---------------------------------------------------------------------
-- 2. gold_consumer_cross_subsidy_matrix (1,984 rows)
--    Grain: (order_id, category_name)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS DISCOM_ANALYTICS.SERVING.GOLD_CONSUMER_CROSS_SUBSIDY_MATRIX (
    ORDER_ID                       VARCHAR(16),
    STATE_ID                       VARCHAR(16),
    DISCOM_ID                      VARCHAR(16),
    CATEGORY_ID                    VARCHAR(16),
    CATEGORY_NAME                  VARCHAR(128),
    TARIFF_SLAB_RS_KWH             FLOAT,
    CROSS_SUBSIDY_PCT              FLOAT,
    VOLTAGE_LEVEL                  VARCHAR(32),
    FINANCIAL_YEAR                 VARCHAR(8),
    ABR_PER_UNIT                   FLOAT,
    ACOS_PER_UNIT                  FLOAT,
    DISCOM_NAME                    VARCHAR(256),
    OWNERSHIP_TYPE                 VARCHAR(32),
    STATE_NAME                     VARCHAR(128),
    REGION                         VARCHAR(64),
    STATE_CODE                     VARCHAR(8),
    IND_TO_AGRI_TARIFF_RATIO       FLOAT,
    COM_TO_DOM_TARIFF_RATIO        FLOAT,
    MAX_TO_MIN_TARIFF_RATIO        FLOAT,
    TARIFF_VS_ABR_SPREAD           FLOAT,
    TARIFF_VS_ACOS_SPREAD          FLOAT,
    SUBSIDY_ROLE                   VARCHAR(24),
    CONSTRAINT PK_GOLD_CS PRIMARY KEY (ORDER_ID, CATEGORY_NAME)
);

-- ---------------------------------------------------------------------
-- 3. gold_tod_adoption_analysis (496 rows)
--    Grain: (discom_id, financial_year)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS DISCOM_ANALYTICS.SERVING.GOLD_TOD_ADOPTION_ANALYSIS (
    STATE_ID                       VARCHAR(16),
    DISCOM_ID                      VARCHAR(16),
    FINANCIAL_YEAR                 VARCHAR(8),
    ORDER_ID                       VARCHAR(16),
    TOD_AVAILABLE                  BOOLEAN,
    VARIABLE_CHARGE_RS_KWH         FLOAT,
    PEAK_RATE_RS_KWH               FLOAT,
    OFF_PEAK_RATE_RS_KWH           FLOAT,
    SOLAR_RATE_RS_KWH              FLOAT,
    PEAK_SURCHARGE_PCT             FLOAT,
    OFF_PEAK_REBATE_PCT            FLOAT,
    SOLAR_REBATE_PCT               FLOAT,
    SLOT_COUNT                     BIGINT,
    RAW_TOD_SCORE                  FLOAT,          -- RAW; synthetic when TOD_AVAILABLE=FALSE
    IS_TOD_SCORE_CONSISTENT        BOOLEAN,
    DISCOM_NAME                    VARCHAR(256),
    OWNERSHIP_TYPE                 VARCHAR(32),
    STATE_NAME                     VARCHAR(128),
    REGION                         VARCHAR(64),
    STATE_CODE                     VARCHAR(8),
    PEAK_TO_SOLAR_SPREAD_RS_KWH    FLOAT,
    EFFECTIVE_TOD_SCORE            FLOAT,          -- USE THIS: NULL for non-ToD rows
    CONSTRAINT PK_GOLD_TOD PRIMARY KEY (DISCOM_ID, FINANCIAL_YEAR)
);

-- ---------------------------------------------------------------------
-- 4. gold_billing_collection_kpis (1,984 rows)
--    Grain: (discom_id, financial_year, consumer_category)
--    UNIT ISOLATION: BILL_AMOUNT / AMOUNT_COLLECTED are NOT on the
--    revenue_cr scale. Never subtract or sum across them; use
--    COLLECTION_EFFICIENCY_PCT (unit-agnostic) only.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS DISCOM_ANALYTICS.SERVING.GOLD_BILLING_COLLECTION_KPIS (
    STATE_ID                       VARCHAR(16),
    DISCOM_ID                      VARCHAR(16),
    EVENT_ID                       VARCHAR(32),
    EVENT_TIMESTAMP_RAW            TIMESTAMP_NTZ,  -- 2033-2040 raw synthetic timestamps
    CONSUMER_CATEGORY              VARCHAR(128),
    BILL_AMOUNT                    FLOAT,          -- DO NOT MIX WITH REVENUE_CR
    AMOUNT_COLLECTED               FLOAT,          -- DO NOT MIX WITH REVENUE_CR
    PAYMENT_STATUS                 VARCHAR(32),
    BILLING_CYCLE                  VARCHAR(16),
    EVENT_TIMESTAMP                TIMESTAMP_NTZ,  -- corrected 2017-2024
    FINANCIAL_YEAR                 VARCHAR(8),
    COLLECTION_EFFICIENCY_PCT      FLOAT,          -- unit-agnostic: USE THIS
    DISCOM_NAME                    VARCHAR(256),
    OWNERSHIP_TYPE                 VARCHAR(32),
    STATE_NAME                     VARCHAR(128),
    REGION                         VARCHAR(64),
    STATE_CODE                     VARCHAR(8),
    UNCOLLECTED_RATIO_PCT          FLOAT,
    AMOUNT_UNIT_NOTE               VARCHAR(128),
    CONSTRAINT PK_GOLD_BC PRIMARY KEY (EVENT_ID)
);

-- ---------------------------------------------------------------------
-- 5. gold_state_energy_transition (256 rows)
--    Grain: (state_id, financial_year); includes ST32 Chandigarh
--    (discom_count = 0). NUCLEAR_MW is synthetic:
--    see HAS_NUCLEAR_SYNTHETIC_FLAG.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS DISCOM_ANALYTICS.SERVING.GOLD_STATE_ENERGY_TRANSITION (
    STATE_ID                       VARCHAR(16),
    FINANCIAL_YEAR                 VARCHAR(8),
    STATE_NAME                     VARCHAR(128),
    REGION                         VARCHAR(64),
    STATE_CODE                     VARCHAR(8),
    COAL_MW                        FLOAT,
    GAS_MW                         FLOAT,
    HYDRO_MW                       FLOAT,
    NUCLEAR_MW                     FLOAT,          -- SYNTHETIC: see flag below
    SOLAR_MW                       FLOAT,
    WIND_MW                        FLOAT,
    BIOMASS_MW                     FLOAT,
    TOTAL_CAPACITY_MW              FLOAT,
    NON_HYDRO_RE_MW                FLOAT,
    RENEWABLE_INCL_HYDRO_MW        FLOAT,
    RENEWABLE_SHARE_PCT            FLOAT,
    TRANSMISSION_LINES_KM          FLOAT,
    SUBSTATIONS                    INTEGER,
    VILLAGES_ELECTRIFIED           INTEGER,
    SMART_METERS                   BIGINT,
    IS_SUBSTATION_YOY_DROP         BOOLEAN,
    PEAK_DEMAND_MW                 FLOAT,
    GENERATION_AVAILABLE_MW        FLOAT,
    SHORTAGE_MW                    FLOAT,
    EVENT_TYPE                     VARCHAR(32),
    EVENT_TIMESTAMP                TIMESTAMP_NTZ,
    HAS_SHORTAGE                   BOOLEAN,
    GEN_MWH_BIOMASS                FLOAT,
    GEN_MWH_COAL                   FLOAT,
    GEN_MWH_GAS                    FLOAT,
    GEN_MWH_HYDRO                  FLOAT,
    GEN_MWH_NUCLEAR                FLOAT,
    GEN_MWH_SOLAR                  FLOAT,
    GEN_MWH_WIND                   FLOAT,
    TOTAL_GENERATION_MWH           FLOAT,
    RE_GENERATION_MWH              FLOAT,
    RE_GENERATION_SHARE_PCT        FLOAT,
    CONS_MU_AGRICULTURAL           FLOAT,
    CONS_MU_COMMERCIAL             FLOAT,
    CONS_MU_DOMESTIC               FLOAT,
    CONS_MU_INDUSTRIAL             FLOAT,
    CONS_MU_OTHERS                 FLOAT,
    TOTAL_CONSUMPTION_MU           FLOAT,
    DISCOM_COUNT                   BIGINT,         -- 0 for ST32 Chandigarh
    AVG_ABR                        FLOAT,
    AVG_ACOS                       FLOAT,
    AVG_ABR_ACOS_GAP               FLOAT,
    AVG_ATC_LOSS_PCT               FLOAT,
    AVG_COMPOSITE_STRESS_INDEX     FLOAT,
    TOTAL_REVENUE_CR               FLOAT,
    TOTAL_PROFIT_LOSS_CR           FLOAT,
    TOTAL_DEBT_CR                  FLOAT,
    HAS_NUCLEAR_SYNTHETIC_FLAG     BOOLEAN,
    SMART_METERS_PER_SUBSTATION    FLOAT,
    PEAK_SHORTAGE_PCT              FLOAT,
    CONSTRAINT PK_GOLD_STATE PRIMARY KEY (STATE_ID, FINANCIAL_YEAR)
);

-- ---------------------------------------------------------------------
-- 6. gold_executive_summary_fy (8 rows)
--    Grain: (financial_year); national_re_capacity_share_pct is a
--    RATIO OF SUMS (not average of ratios).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS DISCOM_ANALYTICS.SERVING.GOLD_EXECUTIVE_SUMMARY_FY (
    FINANCIAL_YEAR                     VARCHAR(8),
    DISCOM_COUNT                       BIGINT,
    AVG_ABR                            FLOAT,
    AVG_ACOS                           FLOAT,
    AVG_ABR_ACOS_GAP                   FLOAT,
    COST_REFLECTIVE_DISCOM_COUNT       BIGINT,
    TOD_ADOPTION_PCT                   FLOAT,
    AVG_EFFECTIVE_TOD_SCORE            FLOAT,
    TOTAL_REVENUE_CR                   FLOAT,
    TOTAL_EXPENSES_CR                  FLOAT,
    TOTAL_SUBSIDY_CR                   FLOAT,
    TOTAL_PROFIT_LOSS_CR               FLOAT,
    TOTAL_DEBT_CR                      FLOAT,
    AVG_ATC_LOSS_PCT                   FLOAT,
    AVG_COMPOSITE_STRESS_INDEX         FLOAT,
    STATE_COUNT                        BIGINT,
    TOTAL_CAPACITY_MW                  FLOAT,
    TOTAL_RE_INCL_HYDRO_MW             FLOAT,
    TOTAL_GENERATION_MWH               FLOAT,
    TOTAL_CONSUMPTION_MU               FLOAT,
    TOTAL_SHORTAGE_MW                  FLOAT,
    STATES_WITH_PEAK_SHORTAGE          BIGINT,
    NATIONAL_RE_CAPACITY_SHARE_PCT     FLOAT,
    CONSTRAINT PK_GOLD_EXEC PRIMARY KEY (FINANCIAL_YEAR)
);

-- ---------------------------------------------------------------------
-- Verification queries (run after data load)
-- ---------------------------------------------------------------------
-- Expected row counts: 496 / 1984 / 496 / 1984 / 256 / 8
SELECT 'FIN' AS MART, COUNT(*) AS ROWS FROM DISCOM_ANALYTICS.SERVING.GOLD_DISCOM_FINANCIAL_PERFORMANCE
UNION ALL SELECT 'CS',   COUNT(*) FROM DISCOM_ANALYTICS.SERVING.GOLD_CONSUMER_CROSS_SUBSIDY_MATRIX
UNION ALL SELECT 'TOD',  COUNT(*) FROM DISCOM_ANALYTICS.SERVING.GOLD_TOD_ADOPTION_ANALYSIS
UNION ALL SELECT 'BC',   COUNT(*) FROM DISCOM_ANALYTICS.SERVING.GOLD_BILLING_COLLECTION_KPIS
UNION ALL SELECT 'STATE',COUNT(*) FROM DISCOM_ANALYTICS.SERVING.GOLD_STATE_ENERGY_TRANSITION
UNION ALL SELECT 'EXEC', COUNT(*) FROM DISCOM_ANALYTICS.SERVING.GOLD_EXECUTIVE_SUMMARY_FY;

-- ST32 Chandigarh must exist with discom_count = 0 across 8 FYs:
SELECT COUNT(*) AS ST32_ROWS FROM DISCOM_ANALYTICS.SERVING.GOLD_STATE_ENERGY_TRANSITION
WHERE STATE_ID = 'ST32' AND DISCOM_COUNT = 0;  -- expected: 8

-- FY24 headline KPIs consistency check:
SELECT AVG_ABR, AVG_ACOS, AVG_ABR_ACOS_GAP, COST_REFLECTIVE_DISCOM_COUNT,
       TOD_ADOPTION_PCT, AVG_EFFECTIVE_TOD_SCORE, NATIONAL_RE_CAPACITY_SHARE_PCT
FROM DISCOM_ANALYTICS.SERVING.GOLD_EXECUTIVE_SUMMARY_FY
WHERE FINANCIAL_YEAR = 'FY24';
-- Expected: 7.13 / 7.60 / -0.47 / 2 / 50.0 / 86.24 / 53.46