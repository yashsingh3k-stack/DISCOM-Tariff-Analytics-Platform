-- Databricks Unity Catalog Setup Script
-- Compatible with DISCOM Tariff Analytics Platform
-- Managed volumes for Databricks Unity Catalog (no LOCATION clause)

CREATE CATALOG IF NOT EXISTS workspace;
CREATE SCHEMA IF NOT EXISTS workspace.discom_project;

-- Managed volume for raw data storage (valid Databricks syntax)
CREATE VOLUME IF NOT EXISTS workspace.discom_project.raw_data;

-- Verify volume creation and list contents (informational)
-- SELECT * FROM system.information_schema.volume_usage WHERE volume_name = 'workspace.discom_project.raw_data';

-- Ensure raw data directory exists at expected path
-- Raw data is ingested from /Volumes/workspace/discom_project/big_data_project
-- (configured in config/pipeline_config.yaml)

-- Compatibility view for Gold marts (mapping team naming to project naming)
-- Note: This view creates an alias; existing Gold marts are NOT renamed
CREATE OR REPLACE VIEW workspace.discom_project.gold_tariff_financials AS
SELECT * FROM workspace.discom_project.gold_discom_financial_performance;

-- Verification queries (run after data build)
-- Expected row counts for local Delta warehouse:
--   gold_discom_financial_performance: 496
--   gold_consumer_cross_subsidy_matrix: 1,984
--   gold_tod_adoption_analysis: 496
--   gold_billing_collection_kpis: 1,984
--   gold_state_energy_transition: 256
--   gold_executive_summary_fy: 8

SELECT 'FIN' AS mart, COUNT(*) AS rows FROM workspace.discom_project.gold_discom_financial_performance
UNION ALL SELECT 'CS',   COUNT(*) FROM workspace.discom_project.gold_consumer_cross_subsidy_matrix
UNION ALL SELECT 'TOD',  COUNT(*) FROM workspace.discom_project.gold_tod_adoption_analysis
UNION ALL SELECT 'BC',   COUNT(*) FROM workspace.discom_project.gold_billing_collection_kpis
UNION ALL SELECT 'STATE',COUNT(*) FROM workspace.discom_project.gold_state_energy_transition
UNION ALL SELECT 'EXEC', COUNT(*) FROM workspace.discom_project.gold_executive_summary_fy;
