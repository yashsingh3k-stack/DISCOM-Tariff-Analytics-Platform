-- Databricks Unity Catalog Setup Script
-- Compatible with DISCOM Tariff Analytics Platform

CREATE CATALOG IF NOT EXISTS workspace;
CREATE SCHEMA IF NOT EXISTS workspace.discom_project;

-- Volume for raw data
CREATE EXTERNAL VOLUME IF NOT EXISTS workspace.discom_project.raw_data
LOCATION '/Volumes/workspace/discom_project/big_data_project';

-- Compatibility view for Gold marts (mapping team naming to project naming)
CREATE OR REPLACE VIEW workspace.discom_project.gold_tariff_financials AS
SELECT * FROM workspace.discom_project.gold_discom_financial_performance;
