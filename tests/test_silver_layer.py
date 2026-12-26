from pathlib import Path
import pytest
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session, load_config

EXPECTED_COUNTS = {
    "dim_state": 32, "dim_discom": 62, "dim_consumer_category": 1984,
    "fact_tariff_order": 496, "fact_tod_structure": 552, "fact_discom_financials": 496,
    "fact_reform_score": 496, "fact_installed_capacity": 256, "fact_infrastructure_stats": 256,
    "fact_electricity_consumption": 1280, "fact_power_generation": 1584,
    "fact_billing_collection_events": 1984, "fact_peak_demand_events": 256,
}
PKS = {
    "dim_state": "state_id", "dim_discom": "discom_id", "dim_consumer_category": "category_id",
    "fact_tariff_order": "order_id", "fact_tod_structure": "tod_id", "fact_discom_financials": "financial_id",
    "fact_reform_score": "score_id", "fact_installed_capacity": "capacity_id", "fact_infrastructure_stats": "infra_id",
    "fact_electricity_consumption": "consumption_id", "fact_power_generation": "generation_id",
    "fact_billing_collection_events": "event_id", "fact_peak_demand_events": "event_id",
}


@pytest.fixture(scope="module")
def spark():
    s = get_spark_session("Test-Silver-Layer")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def rd(spark):
    cfg = load_config()
    base = Path(cfg["local_wsl"]["warehouse_dir"]).resolve() / f"{cfg['local_wsl']['database']}.db"
    return lambda name: spark.read.format("delta").load((base / f"silver_{name}").as_uri())


def test_row_counts_and_total(rd):
    total = 0
    for name, exp in EXPECTED_COUNTS.items():
        cnt = rd(name).count()
        assert cnt == exp, f"silver_{name}: got {cnt}, expected {exp}"
        total += cnt
    assert total == 9734


def test_primary_keys_unique_and_not_null(rd):
    for name, pk in PKS.items():
        df = rd(name)
        assert df.filter(F.col(pk).isNull()).count() == 0, f"{name}.{pk} has NULLs"
        assert df.count() == df.select(pk).distinct().count(), f"{name}.{pk} has duplicates"


def test_foreign_keys_and_st32_chandigarh(rd):
    st, dc, to = rd("dim_state"), rd("dim_discom"), rd("fact_tariff_order")
    assert st.filter("state_id = 'ST32'").count() == 1
    assert dc.select("state_id").distinct().count() == 31
    for tbl in ["dim_discom", "fact_installed_capacity", "fact_infrastructure_stats",
                "fact_electricity_consumption", "fact_power_generation", "fact_peak_demand_events"]:
        df = rd(tbl)
        assert df.join(st.select("state_id"), "state_id", "left_anti").count() == 0, f"{tbl} orphan state_id"
    for tbl in ["fact_tariff_order", "fact_discom_financials", "fact_reform_score", "fact_billing_collection_events"]:
        df = rd(tbl)
        assert df.join(dc.select("discom_id"), "discom_id", "left_anti").count() == 0, f"{tbl} orphan discom_id"
    for tbl in ["dim_consumer_category", "fact_tod_structure"]:
        df = rd(tbl)
        assert df.join(to.select("order_id"), "order_id", "left_anti").count() == 0, f"{tbl} orphan order_id"


def test_timestamp_16yr_fix(rd):
    for tbl in ["fact_billing_collection_events", "fact_peak_demand_events"]:
        df = rd(tbl)
        assert df.filter(F.col("event_timestamp").isNull()).count() == 0
        yr_min, yr_max = df.agg(F.min(F.year("event_timestamp")), F.max(F.year("event_timestamp"))).first()
        assert 2017 <= yr_min and yr_max <= 2024
        assert df.filter(F.year("event_timestamp_raw") - F.year("event_timestamp") != 16).count() == 0


def test_tariff_tod_and_reform_flags(rd):
    to, tod, rs = rd("fact_tariff_order"), rd("fact_tod_structure"), rd("fact_reform_score")
    pos_ids = {r.order_id for r in to.filter("abr_acos_gap > 0").select("order_id").collect()}
    assert pos_ids == {"TO0248", "TO0480"}
    assert to.filter("tod_available").count() == 184
    assert tod.count() == 552
    assert rs.filter(~F.col("is_tod_score_consistent")).count() == 312
    assert rs.filter((~F.col("tod_available")) & (F.col("tod_score") > 80)).count() == 91


def test_arithmetic_and_numeric_health(rd):
    to, fin, cap, pe = rd("fact_tariff_order"), rd("fact_discom_financials"), rd("fact_installed_capacity"), rd("fact_peak_demand_events")
    mw_sum = sum(F.col(c) for c in ["coal_mw", "gas_mw", "hydro_mw", "nuclear_mw", "solar_mw", "wind_mw", "biomass_mw"])
    assert to.filter(F.abs((F.col("abr_per_unit") - F.col("acos_per_unit")) - F.col("abr_acos_gap")) > 0.02).count() == 0
    assert fin.filter(F.abs((F.col("revenue_cr") + F.col("subsidy_received_cr") - F.col("expenses_cr")) - F.col("profit_loss_cr")) > 0.02).count() == 0
    assert cap.filter(F.abs(mw_sum - F.col("total_capacity_mw")) > 0.02).count() == 0
    assert pe.filter(F.abs(F.greatest(F.lit(0.0), F.col("peak_demand_mw") - F.col("generation_available_mw")) - F.col("shortage_mw")) > 0.02).count() == 0
    for name in EXPECTED_COUNTS:
        df = rd(name)
        for f in df.schema.fields:
            if f.dataType.simpleString() in ("double", "float"):
                assert df.filter(F.isnan(f.name) | F.col(f.name).isin(float("inf"), float("-inf"))).count() == 0, f"{name}.{f.name}"
