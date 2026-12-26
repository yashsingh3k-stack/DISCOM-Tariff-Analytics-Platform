from pathlib import Path
import pytest
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session, load_config

GOLD_GRAINS = {
    "discom_financial_performance": (["discom_id", "financial_year"], 496),
    "consumer_cross_subsidy_matrix": (["order_id", "category_name"], 1984),
    "tod_adoption_analysis": (["discom_id", "financial_year"], 496),
    "billing_collection_kpis": (["discom_id", "financial_year", "consumer_category"], 1984),
    "state_energy_transition": (["state_id", "financial_year"], 256),
    "executive_summary_fy": (["financial_year"], 8),
}
EXPECTED_TOD_BY_FY = {"FY17": 18, "FY18": 16, "FY19": 16, "FY20": 15, "FY21": 21, "FY22": 26, "FY23": 41, "FY24": 31}


@pytest.fixture(scope="module")
def spark():
    s = get_spark_session("Test-Gold-Analytics")
    s.conf.set("spark.sql.shuffle.partitions", "4")
    s.conf.set("spark.sql.adaptive.enabled", "false")
    yield s
    try:
        s.catalog.clearCache()
    finally:
        s.stop()


@pytest.fixture(scope="module")
def base_path():
    cfg = load_config()
    return Path(cfg["local_wsl"]["warehouse_dir"]).resolve() / f"{cfg['local_wsl']['database']}.db"


@pytest.fixture(scope="module")
def gold(spark, base_path):
    return {nm: spark.read.format("delta").load((base_path / f"gold_{nm}").as_uri()).cache() for nm in GOLD_GRAINS}


@pytest.fixture(scope="module")
def silver(spark, base_path):
    names = ["fact_discom_financials", "fact_installed_capacity", "fact_power_generation",
             "fact_electricity_consumption", "fact_peak_demand_events"]
    return {nm: spark.read.format("delta").load((base_path / f"silver_{nm}").as_uri()).cache() for nm in names}


def test_gold_row_counts_and_grain_uniqueness(gold):
    total = 0
    for nm, (keys, exp_n) in GOLD_GRAINS.items():
        df = gold[nm]
        assert df.count() == exp_n, f"gold_{nm} count mismatch"
        null_expr = F.sum(F.greatest(*[F.col(k).isNull().cast("int") for k in keys])) if len(keys) > 1 else F.sum(F.col(keys[0]).isNull().cast("int"))
        assert (df.agg(null_expr).first()[0] or 0) == 0, f"gold_{nm} NULL grain keys"
        assert df.select(*keys).distinct().count() == exp_n, f"gold_{nm} duplicate grain keys"
        total += exp_n
    assert total == 5224


def test_silver_to_gold_reconciliation(gold, silver):
    checks = [
        (gold["discom_financial_performance"], "revenue_cr", silver["fact_discom_financials"], "revenue_cr", "fin.revenue_cr"),
        (gold["discom_financial_performance"], "expenses_cr", silver["fact_discom_financials"], "expenses_cr", "fin.expenses_cr"),
        (gold["discom_financial_performance"], "profit_loss_cr", silver["fact_discom_financials"], "profit_loss_cr", "fin.profit_loss_cr"),
        (gold["discom_financial_performance"], "accumulated_debt_cr", silver["fact_discom_financials"], "accumulated_debt_cr", "fin.accumulated_debt_cr"),
        (gold["state_energy_transition"], "total_capacity_mw", silver["fact_installed_capacity"], "total_capacity_mw", "state.total_capacity_mw"),
        (gold["state_energy_transition"], "total_generation_mwh", silver["fact_power_generation"], "generation_mwh", "state.generation_mwh"),
        (gold["state_energy_transition"], "total_consumption_mu", silver["fact_electricity_consumption"], "consumption_mu", "state.consumption_mu"),
        (gold["state_energy_transition"], "shortage_mw", silver["fact_peak_demand_events"], "shortage_mw", "state.shortage_mw"),
        (gold["executive_summary_fy"], "total_revenue_cr", silver["fact_discom_financials"], "revenue_cr", "exec.total_revenue_cr"),
        (gold["executive_summary_fy"], "total_profit_loss_cr", silver["fact_discom_financials"], "profit_loss_cr", "exec.total_profit_loss_cr"),
        (gold["executive_summary_fy"], "total_capacity_mw", silver["fact_installed_capacity"], "total_capacity_mw", "exec.total_capacity_mw"),
    ]
    for g_df, g_col, s_df, s_col, label in checks:
        g_sum = float(g_df.agg(F.sum(g_col)).first()[0] or 0.0)
        s_sum = float(s_df.agg(F.sum(s_col)).first()[0] or 0.0)
        assert abs(g_sum - s_sum) < 0.01, f"{label}: gold={g_sum:.4f} vs silver={s_sum:.4f}"


def test_cost_reflective_and_fy17_yoy_nulls(gold):
    g_fin = gold["discom_financial_performance"]
    assert {r.order_id for r in g_fin.filter("is_cost_reflective").select("order_id").collect()} == {"TO0248", "TO0480"}
    fy17 = g_fin.filter("financial_year = 'FY17'")
    assert fy17.count() == 62
    for col in ("abr_acos_gap_yoy_delta", "atc_loss_yoy_delta", "profit_loss_yoy_delta", "debt_yoy_delta"):
        assert fy17.filter(F.col(col).isNotNull()).count() == 0


def test_tod_masking_and_fy_counts(gold):
    g_tod = gold["tod_adoption_analysis"]
    assert {r.financial_year: r[1] for r in g_tod.filter("tod_available").groupBy("financial_year").count().collect()} == EXPECTED_TOD_BY_FY
    assert g_tod.filter((~F.col("tod_available")) & F.col("effective_tod_score").isNotNull()).count() == 0
    assert g_tod.filter((~F.col("tod_available")) & (F.col("slot_count") != 0)).count() == 0
    assert g_tod.filter(F.col("tod_available") & (F.col("slot_count") != 3)).count() == 0


def test_st32_chandigarh_and_billing_isolation(gold):
    g_st = gold["state_energy_transition"]
    assert g_st.select("state_id").distinct().count() == 32
    assert g_st.filter("state_id = 'ST32' AND discom_count = 0").count() == 8
    g_bc = gold["billing_collection_kpis"]
    yr_min, yr_max = g_bc.agg(F.min(F.year("event_timestamp")), F.max(F.year("event_timestamp"))).first()
    assert 2017 <= yr_min and yr_max <= 2024
    assert g_bc.filter(F.col("amount_unit_note").isNull()).count() == 0


def test_gold_numeric_health(gold):
    for nm, df in gold.items():
        num_cols = [f.name for f in df.schema.fields if f.dataType.simpleString() in ("double", "float")]
        if not num_cols:
            continue
        exprs = [F.sum((F.isnan(c) | F.col(c).isin(float("inf"), float("-inf"))).cast("int")).alias(c) for c in num_cols]
        bad = {k: v for k, v in df.agg(*exprs).first().asDict().items() if v}
        assert not bad, f"gold_{nm} NaN/Inf: {bad}"
