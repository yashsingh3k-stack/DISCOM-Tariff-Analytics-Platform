from pathlib import Path
from pyspark.sql import Window, functions as F
from src.utils.spark_session import get_spark_session, load_config, stop_spark_session


def _paths(cfg):
    env = cfg["environment"]
    if env == "local_wsl":
        base = Path(cfg["local_wsl"]["warehouse_dir"]).resolve() / f"{cfg['local_wsl']['database']}.db"
        return env, base, None
    return env, None, f"{cfg[env]['catalog']}.{cfg[env]['schema']}"


def read_bronze(spark, cfg, name):
    env, base, db = _paths(cfg)
    if env == "local_wsl":
        return spark.read.format("delta").load((base / f"bronze_{name}").as_uri())
    return spark.table(f"{db}.bronze_{name}")


def write_silver(cfg, df, name):
    env, base, db = _paths(cfg)
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if env == "local_wsl":
        writer.save((base / f"silver_{name}").as_uri())
    else:
        writer.saveAsTable(f"{db}.silver_{name}")
    cnt = df.count()
    print(f"[SILVER] silver_{name:30s}: {cnt:5d} rows")
    return cnt


def check_pk(df, pk, name):
    nulls = df.filter(F.col(pk).isNull()).count()
    dups = df.count() - df.select(pk).distinct().count()
    assert nulls == 0 and dups == 0, f"{name} PK {pk}: nulls={nulls}, dups={dups}"


def check_fk(df, fk, ref_df, ref_pk, label):
    orphans = df.select(fk).distinct().join(ref_df.select(ref_pk), df[fk] == ref_df[ref_pk], "left_anti").count()
    assert orphans == 0, f"{label}: {orphans} orphan keys on {fk}"


def main():
    cfg = load_config()
    spark = get_spark_session("DISCOM-Silver-Star-Schema")
    rb = lambda n: read_bronze(spark, cfg, n)

    # 3 Conformed Dimensions
    dim_state = rb("state").select(
        F.trim("state_id").alias("state_id"), F.trim("state_name").alias("state_name"),
        F.trim("region").alias("region"), F.upper(F.trim("state_code")).alias("state_code"),
    )
    dim_discom = rb("discom").select(
        F.trim("discom_id").alias("discom_id"), F.trim("state_id").alias("state_id"),
        F.trim("discom_name").alias("discom_name"), F.trim("ownership_type").alias("ownership_type"),
        F.trim("service_rating").alias("service_rating"),
        (F.trim("ownership_type") == "Private").alias("is_private"),
    )
    dim_cat = rb("consumer_category").select(
        F.trim("category_id").alias("category_id"), F.trim("order_id").alias("order_id"),
        F.trim("category_name").alias("category_name"),
        F.col("tariff_slab_rs_kwh").cast("double").alias("tariff_slab_rs_kwh"),
        F.col("cross_subsidy_pct").cast("double").alias("cross_subsidy_pct"),
        F.trim("voltage_level").alias("voltage_level"),
    )

    # 10 Conformed Facts
    f_to = rb("tariff_order").select(
        F.trim("order_id").alias("order_id"), F.trim("discom_id").alias("discom_id"),
        F.trim("financial_year").alias("financial_year"),
        F.col("abr_per_unit").cast("double"), F.col("acos_per_unit").cast("double"),
        F.col("abr_acos_gap").cast("double"), F.col("fixed_charge_rs_kw").cast("double"),
        F.col("variable_charge_rs_kwh").cast("double"), F.col("fixed_cost_recovery_pct").cast("double"),
        F.col("tod_available").cast("boolean").alias("tod_available"),
        F.to_date("order_date").alias("order_date"),
    )
    f_tod = rb("tod_structure").select(
        F.trim("tod_id").alias("tod_id"), F.trim("order_id").alias("order_id"),
        F.trim("slot_type").alias("slot_type"), F.trim("time_range").alias("time_range"),
        F.col("rate_rs_kwh").cast("double"), F.col("surcharge_or_rebate_pct").cast("double"),
    )
    f_fin = rb("discom_financials").select(
        F.trim("financial_id").alias("financial_id"), F.trim("discom_id").alias("discom_id"),
        F.trim("financial_year").alias("financial_year"),
        F.col("revenue_cr").cast("double"), F.col("expenses_cr").cast("double"),
        F.col("subsidy_received_cr").cast("double"), F.col("accumulated_debt_cr").cast("double"),
        F.col("atc_loss_pct").cast("double"), F.col("profit_loss_cr").cast("double"),
    ).withColumn(
        "net_margin_pct",
        F.when(F.col("revenue_cr") != 0, F.round(F.col("profit_loss_cr") / F.col("revenue_cr") * 100, 2)),
    ).withColumn(
        "subsidy_dependency_pct",
        F.when(
            (F.col("revenue_cr") + F.col("subsidy_received_cr")) != 0,
            F.round(F.col("subsidy_received_cr") / (F.col("revenue_cr") + F.col("subsidy_received_cr")) * 100, 2),
        ),
    )
    f_rs = rb("reform_score").select(
        F.trim("score_id").alias("score_id"), F.trim("discom_id").alias("discom_id"),
        F.trim("financial_year").alias("financial_year"),
        F.col("abr_acos_score").cast("double"), F.col("fixed_cost_score").cast("double"),
        F.col("tod_score").cast("double"), F.col("td_loss_score").cast("double"),
        F.col("composite_stress_index").cast("double"), F.col("re_readiness_score").cast("double"),
    ).join(f_to.select("discom_id", "financial_year", "tod_available"), ["discom_id", "financial_year"], "left"
    ).withColumn(
        "is_tod_score_consistent",
        F.coalesce(F.col("tod_available"), F.lit(False)) | (F.col("tod_score") == 0),
    )

    cap_cols = ["coal_mw", "gas_mw", "hydro_mw", "nuclear_mw", "solar_mw", "wind_mw", "biomass_mw", "total_capacity_mw"]
    f_cap = rb("installed_capacity").select(
        F.trim("capacity_id").alias("capacity_id"), F.trim("state_id").alias("state_id"),
        F.trim("financial_year").alias("financial_year"),
        *[F.col(c).cast("double") for c in cap_cols],
    ).withColumn(
        "non_hydro_re_mw", F.round(F.col("solar_mw") + F.col("wind_mw") + F.col("biomass_mw"), 2)
    ).withColumn(
        "renewable_incl_hydro_mw", F.round(F.col("non_hydro_re_mw") + F.col("hydro_mw"), 2)
    ).withColumn(
        "renewable_share_pct",
        F.when(F.col("total_capacity_mw") > 0, F.round(F.col("renewable_incl_hydro_mw") / F.col("total_capacity_mw") * 100, 2)),
    )

    w_st = Window.partitionBy("state_id").orderBy("financial_year")
    f_inf = rb("infrastructure_stats").select(
        F.trim("infra_id").alias("infra_id"), F.trim("state_id").alias("state_id"),
        F.trim("financial_year").alias("financial_year"),
        F.col("transmission_lines_km").cast("double"), F.col("substations").cast("int"),
        F.col("villages_electrified").cast("int"), F.col("smart_meters").cast("long"),
    ).withColumn("is_substation_yoy_drop", F.coalesce(F.col("substations") < F.lag("substations").over(w_st), F.lit(False)))

    f_ec = rb("electricity_consumption").select(
        F.trim("consumption_id").alias("consumption_id"), F.trim("state_id").alias("state_id"),
        F.col("year").cast("int").alias("year"), F.trim("sector").alias("sector"),
        F.col("consumption_mu").cast("double"), F.trim("data_source").alias("data_source"),
    ).withColumn("financial_year", F.concat(F.lit("FY"), F.lpad((F.col("year") % 100).cast("string"), 2, "0")))

    f_pg = rb("power_generation").select(
        F.trim("generation_id").alias("generation_id"), F.trim("state_id").alias("state_id"),
        F.to_date("generation_date").alias("generation_date"), F.trim("source_type").alias("source_type"),
        F.col("generation_mwh").cast("double"), F.trim("data_source").alias("data_source"),
    ).withColumn("financial_year", F.concat(F.lit("FY"), F.lpad((F.year("generation_date") % 100).cast("string"), 2, "0")))

    # Fix +16 year synthetic timestamp offset (2033-2040 -> 2017-2024)
    f_bc = rb("billing_collection_events").select(
        F.trim("event_id").alias("event_id"), F.trim("discom_id").alias("discom_id"),
        F.to_timestamp("event_timestamp").alias("event_timestamp_raw"),
        F.trim("consumer_category").alias("consumer_category"),
        F.col("bill_amount").cast("double"), F.col("amount_collected").cast("double"),
        F.trim("payment_status").alias("payment_status"), F.trim("billing_cycle").alias("billing_cycle"),
    ).withColumn("event_timestamp", F.expr("timestampadd(YEAR, -16, event_timestamp_raw)")
    ).withColumn("financial_year", F.regexp_extract("billing_cycle", r"(FY\d{2})", 1)
    ).withColumn(
        "collection_efficiency_pct",
        F.when(F.col("bill_amount") > 0, F.round(F.col("amount_collected") / F.col("bill_amount") * 100, 2)),
    )

    f_pe = rb("peak_demand_events").select(
        F.trim("event_id").alias("event_id"), F.trim("state_id").alias("state_id"),
        F.to_timestamp("event_timestamp").alias("event_timestamp_raw"),
        F.col("peak_demand_mw").cast("double"), F.col("generation_available_mw").cast("double"),
        F.col("shortage_mw").cast("double"), F.trim("event_type").alias("event_type"),
    ).withColumn("event_timestamp", F.expr("timestampadd(YEAR, -16, event_timestamp_raw)")
    ).withColumn("event_year", F.year("event_timestamp")
    ).withColumn("financial_year", F.concat(F.lit("FY"), F.lpad((F.col("event_year") % 100).cast("string"), 2, "0"))
    ).withColumn("has_shortage", F.col("shortage_mw") > 0)

    outputs = [
        ("dim_state", dim_state, "state_id"), ("dim_discom", dim_discom, "discom_id"),
        ("dim_consumer_category", dim_cat, "category_id"), ("fact_tariff_order", f_to, "order_id"),
        ("fact_tod_structure", f_tod, "tod_id"), ("fact_discom_financials", f_fin, "financial_id"),
        ("fact_reform_score", f_rs, "score_id"), ("fact_installed_capacity", f_cap, "capacity_id"),
        ("fact_infrastructure_stats", f_inf, "infra_id"), ("fact_electricity_consumption", f_ec, "consumption_id"),
        ("fact_power_generation", f_pg, "generation_id"), ("fact_billing_collection_events", f_bc, "event_id"),
        ("fact_peak_demand_events", f_pe, "event_id"),
    ]
    for name, df, pk in outputs:
        check_pk(df, pk, name)
    for tbl, df in [
        ("dim_discom", dim_discom), ("fact_installed_capacity", f_cap), ("fact_infrastructure_stats", f_inf),
        ("fact_electricity_consumption", f_ec), ("fact_power_generation", f_pg), ("fact_peak_demand_events", f_pe),
    ]:
        check_fk(df, "state_id", dim_state, "state_id", tbl)
    for tbl, df in [
        ("fact_tariff_order", f_to), ("fact_discom_financials", f_fin),
        ("fact_reform_score", f_rs), ("fact_billing_collection_events", f_bc),
    ]:
        check_fk(df, "discom_id", dim_discom, "discom_id", tbl)
    for tbl, df in [("dim_consumer_category", dim_cat), ("fact_tod_structure", f_tod)]:
        check_fk(df, "order_id", f_to, "order_id", tbl)

    total = sum(write_silver(cfg, df, name) for name, df, _ in outputs)
    print(f"[SILVER] ALL 13 TABLES COMPLETE | TOTAL ROWS: {total} | PK/FK CHECKS PASSED")
    stop_spark_session(spark, cfg)


if __name__ == "__main__":
    main()
