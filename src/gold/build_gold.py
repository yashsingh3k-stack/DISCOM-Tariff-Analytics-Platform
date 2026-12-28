import re
from pathlib import Path
from pyspark.sql import Window, functions as F
from src.utils.spark_session import get_spark_session, load_config, stop_spark_session

EXPECTED_TOD_BY_FY = {"FY17": 18, "FY18": 16, "FY19": 16, "FY20": 15, "FY21": 21, "FY22": 26, "FY23": 41, "FY24": 31}


def _paths(cfg):
    env = cfg["environment"]
    if env == "local_wsl":
        return env, Path(cfg["local_wsl"]["warehouse_dir"]).resolve() / f"{cfg['local_wsl']['database']}.db", None
    return env, None, f"{cfg[env]['catalog']}.{cfg[env]['schema']}"


def _safe_col(val: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", val.strip().lower()).strip("_")


def read_silver(spark, cfg, name):
    env, base, db = _paths(cfg)
    if env == "local_wsl":
        return spark.read.format("delta").load((base / f"silver_{name}").as_uri())
    return spark.table(f"{db}.silver_{name}")


def write_gold(cfg, df, name):
    env, base, db = _paths(cfg)
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if env == "local_wsl":
        writer.save((base / f"gold_{name}").as_uri())
    else:
        writer.saveAsTable(f"{db}.gold_{name}")
    cnt = df.count()
    print(f"[GOLD] gold_{name:35s}: {cnt:5d} rows")
    return cnt


def check_grain(df, keys, name):
    null_expr = F.sum(F.greatest(*[F.col(k).isNull().cast("int") for k in keys])) if len(keys) > 1 else F.sum(F.col(keys[0]).isNull().cast("int"))
    nulls = df.agg(null_expr).first()[0] or 0
    cnt = df.count()
    uniq = df.select(*keys).distinct().count()
    assert nulls == 0 and cnt == uniq, f"{name} grain {keys}: nulls={nulls}, rows={cnt}, distinct={uniq}"


def check_numeric_health(df, name):
    num_cols = [f.name for f in df.schema.fields if f.dataType.simpleString() in ("double", "float")]
    if not num_cols:
        return
    exprs = [F.sum((F.isnan(c) | F.col(c).isin(float("inf"), float("-inf"))).cast("int")).alias(c) for c in num_cols]
    row = df.agg(*exprs).first().asDict()
    bad = {k: v for k, v in row.items() if v}
    assert not bad, f"{name} NaN/Inf detected: {bad}"


def check_sum_eq(df_a, col_a, df_b, col_b, label, tol=0.01):
    a = float(df_a.agg(F.sum(col_a)).first()[0] or 0.0)
    b = float(df_b.agg(F.sum(col_b)).first()[0] or 0.0)
    assert abs(a - b) < tol, f"Reconcile failed [{label}]: gold={a:.4f} vs silver={b:.4f}"
    print(f"[RECONCILE OK] {label:32s}: {a:,.2f} == {b:,.2f}")


def main():
    cfg = load_config()
    spark = get_spark_session("DISCOM-Gold-Analytics")
    if cfg["environment"] == "local_wsl":
        spark.conf.set("spark.sql.shuffle.partitions", "4")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
    rs = lambda n: read_silver(spark, cfg, n).cache()
    try:
        dim_st, dim_dc, dim_cat = rs("dim_state"), rs("dim_discom"), rs("dim_consumer_category")
        f_to, f_tod, f_fin, f_rs = rs("fact_tariff_order"), rs("fact_tod_structure"), rs("fact_discom_financials"), rs("fact_reform_score")
        f_cap, f_inf = rs("fact_installed_capacity"), rs("fact_infrastructure_stats")
        f_ec, f_pg = rs("fact_electricity_consumption"), rs("fact_power_generation")
        f_bc, f_pe = rs("fact_billing_collection_events"), rs("fact_peak_demand_events")

        for df, keys, nm in [
            (f_to, ["discom_id", "financial_year"], "silver_fact_tariff_order"),
            (f_fin, ["discom_id", "financial_year"], "silver_fact_discom_financials"),
            (f_rs, ["discom_id", "financial_year"], "silver_fact_reform_score"),
            (f_cap, ["state_id", "financial_year"], "silver_fact_installed_capacity"),
            (f_inf, ["state_id", "financial_year"], "silver_fact_infrastructure_stats"),
            (f_pe, ["state_id", "financial_year"], "silver_fact_peak_demand_events"),
        ]:
            check_grain(df, keys, nm)

        # 1. gold_discom_financial_performance (496 rows)
        w_d = Window.partitionBy("discom_id").orderBy("financial_year")
        g_fin = (
            f_to.join(f_fin.drop("financial_id"), ["discom_id", "financial_year"], "inner")
            .join(f_rs.drop("score_id", "tod_available"), ["discom_id", "financial_year"], "inner")
            .join(dim_dc, "discom_id", "inner")
            .join(dim_st, "state_id", "inner")
            .withColumn("cost_recovery_ratio_pct", F.when(F.col("acos_per_unit") > 0, F.round(F.col("abr_per_unit") / F.col("acos_per_unit") * 100, 2)))
            .withColumn("is_cost_reflective", F.col("abr_acos_gap") >= 0)
            .withColumn("debt_to_revenue_ratio", F.when(F.col("revenue_cr") > 0, F.round(F.col("accumulated_debt_cr") / F.col("revenue_cr"), 2)))
            .withColumn(
                "stress_band",
                F.when(F.col("composite_stress_index").isNull(), F.lit(None).cast("string"))
                .when(F.col("composite_stress_index") < 25, "Low")
                .when(F.col("composite_stress_index") < 45, "Moderate")
                .when(F.col("composite_stress_index") < 65, "High")
                .otherwise("Critical"),
            )
            .withColumn("abr_acos_gap_yoy_delta", F.round(F.col("abr_acos_gap") - F.lag("abr_acos_gap").over(w_d), 2))
            .withColumn("atc_loss_yoy_delta", F.round(F.col("atc_loss_pct") - F.lag("atc_loss_pct").over(w_d), 2))
            .withColumn("profit_loss_yoy_delta", F.round(F.col("profit_loss_cr") - F.lag("profit_loss_cr").over(w_d), 2))
            .withColumn("debt_yoy_delta", F.round(F.col("accumulated_debt_cr") - F.lag("accumulated_debt_cr").over(w_d), 2))
        )

        g_fin = g_fin.cache()

        # 2. gold_consumer_cross_subsidy_matrix (1,984 rows)
        cat_l = F.lower("category_name")
        cat_ratios = (
            dim_cat.groupBy("order_id").agg(
                F.avg(F.when(cat_l.rlike("industr"), F.col("tariff_slab_rs_kwh"))).alias("_ind"),
                F.avg(F.when(cat_l.rlike("agri"), F.col("tariff_slab_rs_kwh"))).alias("_agri"),
                F.avg(F.when(cat_l.rlike("commerc"), F.col("tariff_slab_rs_kwh"))).alias("_com"),
                F.avg(F.when(cat_l.rlike("dom|resid"), F.col("tariff_slab_rs_kwh"))).alias("_dom"),
                F.max("tariff_slab_rs_kwh").alias("_max_t"),
                F.min("tariff_slab_rs_kwh").alias("_min_t"),
            )
            .withColumn("ind_to_agri_tariff_ratio", F.when(F.col("_agri") > 0, F.round(F.col("_ind") / F.col("_agri"), 2)))
            .withColumn("com_to_dom_tariff_ratio", F.when(F.col("_dom") > 0, F.round(F.col("_com") / F.col("_dom"), 2)))
            .withColumn("max_to_min_tariff_ratio", F.when(F.col("_min_t") > 0, F.round(F.col("_max_t") / F.col("_min_t"), 2)))
            .drop("_ind", "_agri", "_com", "_dom", "_max_t", "_min_t")
        )
        g_cs = (
            dim_cat.join(f_to.select("order_id", "discom_id", "financial_year", "abr_per_unit", "acos_per_unit"), "order_id", "inner")
            .join(dim_dc.select("discom_id", "state_id", "discom_name", "ownership_type"), "discom_id", "inner")
            .join(dim_st.select("state_id", "state_name", "region", "state_code"), "state_id", "inner")
            .join(cat_ratios, "order_id", "left")
            .withColumn("tariff_vs_abr_spread", F.round(F.col("tariff_slab_rs_kwh") - F.col("abr_per_unit"), 2))
            .withColumn("tariff_vs_acos_spread", F.round(F.col("tariff_slab_rs_kwh") - F.col("acos_per_unit"), 2))
            .withColumn(
                "subsidy_role",
                F.when(F.col("cross_subsidy_pct") > 0, "Subsidy Payer")
                .when(F.col("cross_subsidy_pct") < 0, "Subsidy Receiver")
                .otherwise("Neutral"),
            )
        )

        # 3. gold_tod_adoption_analysis (496 rows — pre-pivot prevents 3x fan-out)
        slots = {r[0] for r in f_tod.select("slot_type").distinct().collect()}
        assert slots <= {"Peak", "Off-Peak", "Solar"}, f"Unexpected slot_type values: {slots}"
        tod_piv = f_tod.groupBy("order_id").agg(
            F.max(F.when(F.col("slot_type") == "Peak", F.col("rate_rs_kwh"))).alias("peak_rate_rs_kwh"),
            F.max(F.when(F.col("slot_type") == "Off-Peak", F.col("rate_rs_kwh"))).alias("off_peak_rate_rs_kwh"),
            F.max(F.when(F.col("slot_type") == "Solar", F.col("rate_rs_kwh"))).alias("solar_rate_rs_kwh"),
            F.max(F.when(F.col("slot_type") == "Peak", F.col("surcharge_or_rebate_pct"))).alias("peak_surcharge_pct"),
            F.max(F.when(F.col("slot_type") == "Off-Peak", F.col("surcharge_or_rebate_pct"))).alias("off_peak_rebate_pct"),
            F.max(F.when(F.col("slot_type") == "Solar", F.col("surcharge_or_rebate_pct"))).alias("solar_rebate_pct"),
            F.count("tod_id").alias("slot_count"),
        )
        g_tod = (
            f_to.select("order_id", "discom_id", "financial_year", "tod_available", "variable_charge_rs_kwh")
            .join(tod_piv, "order_id", "left")
            .join(f_rs.select("discom_id", "financial_year", F.col("tod_score").alias("raw_tod_score"), "is_tod_score_consistent"), ["discom_id", "financial_year"], "inner")
            .join(dim_dc.select("discom_id", "state_id", "discom_name", "ownership_type"), "discom_id", "inner")
            .join(dim_st.select("state_id", "state_name", "region", "state_code"), "state_id", "inner")
            .withColumn("slot_count", F.coalesce(F.col("slot_count"), F.lit(0)))
            .withColumn("peak_to_solar_spread_rs_kwh", F.round(F.col("peak_rate_rs_kwh") - F.col("solar_rate_rs_kwh"), 2))
            .withColumn("effective_tod_score", F.when(F.col("tod_available"), F.col("raw_tod_score")))
        )

        # 4. gold_billing_collection_kpis (1,984 rows — unit-isolated)
        g_bc = (
            f_bc.join(dim_dc.select("discom_id", "state_id", "discom_name", "ownership_type"), "discom_id", "inner")
            .join(dim_st.select("state_id", "state_name", "region", "state_code"), "state_id", "inner")
            .withColumn("uncollected_ratio_pct", F.when(F.col("collection_efficiency_pct").isNotNull(), F.round(100.0 - F.col("collection_efficiency_pct"), 2)))
            .withColumn("amount_unit_note", F.lit("Verify unit scale (~INR thousands); do not mix with revenue_cr"))
        )

        # 5. gold_state_energy_transition (256 rows — 32 states incl. ST32 Chandigarh)
        re_mask = F.lower("source_type").rlike("solar|wind|hydro|bio|renew")
        re_labels = sorted(r[0] for r in f_pg.filter(re_mask).select("source_type").distinct().collect())
        non_re_labels = sorted(r[0] for r in f_pg.filter(~re_mask).select("source_type").distinct().collect())
        print(f"[INFO] RE source_types={re_labels} | Non-RE={non_re_labels}")

        pg_piv = f_pg.groupBy("state_id", "financial_year").pivot("source_type").agg(F.sum("generation_mwh")).na.fill(0.0)
        for c in pg_piv.columns:
            if c not in ("state_id", "financial_year"):
                pg_piv = pg_piv.withColumnRenamed(c, f"gen_mwh_{_safe_col(c)}")
        pg_tot = f_pg.groupBy("state_id", "financial_year").agg(
            F.sum("generation_mwh").alias("total_generation_mwh"),
            F.sum(F.when(re_mask, F.col("generation_mwh")).otherwise(0.0)).alias("re_generation_mwh"),
        )
        pg_agg = pg_piv.join(pg_tot, ["state_id", "financial_year"], "inner").withColumn(
            "re_generation_share_pct", F.when(F.col("total_generation_mwh") > 0, F.round(F.col("re_generation_mwh") / F.col("total_generation_mwh") * 100, 2))
        )

        ec_piv = f_ec.groupBy("state_id", "financial_year").pivot("sector").agg(F.sum("consumption_mu")).na.fill(0.0)
        for c in ec_piv.columns:
            if c not in ("state_id", "financial_year"):
                ec_piv = ec_piv.withColumnRenamed(c, f"cons_mu_{_safe_col(c)}")
        ec_agg = ec_piv.join(f_ec.groupBy("state_id", "financial_year").agg(F.sum("consumption_mu").alias("total_consumption_mu")), ["state_id", "financial_year"], "inner")

        dc_st_agg = g_fin.groupBy("state_id", "financial_year").agg(
            F.countDistinct("discom_id").alias("discom_count"),
            F.round(F.avg("abr_per_unit"), 2).alias("avg_abr"),
            F.round(F.avg("acos_per_unit"), 2).alias("avg_acos"),
            F.round(F.avg("abr_acos_gap"), 2).alias("avg_abr_acos_gap"),
            F.round(F.avg("atc_loss_pct"), 2).alias("avg_atc_loss_pct"),
            F.round(F.avg("composite_stress_index"), 2).alias("avg_composite_stress_index"),
            F.sum("revenue_cr").alias("total_revenue_cr"),
            F.sum("profit_loss_cr").alias("total_profit_loss_cr"),
            F.sum("accumulated_debt_cr").alias("total_debt_cr"),
        )

        spine = dim_st.crossJoin(f_to.select("financial_year").distinct())
        g_state = (
            spine.join(f_cap.drop("capacity_id"), ["state_id", "financial_year"], "left")
            .join(f_inf.drop("infra_id"), ["state_id", "financial_year"], "left")
            .join(f_pe.drop("event_id", "event_timestamp_raw", "event_year"), ["state_id", "financial_year"], "left")
            .join(pg_agg, ["state_id", "financial_year"], "left")
            .join(ec_agg, ["state_id", "financial_year"], "left")
            .join(dc_st_agg, ["state_id", "financial_year"], "left")
            .withColumn("discom_count", F.coalesce(F.col("discom_count"), F.lit(0)))
            .withColumn("has_nuclear_synthetic_flag", F.coalesce(F.col("nuclear_mw") > 0, F.lit(False)))
            .withColumn("smart_meters_per_substation", F.when(F.col("substations") > 0, F.round(F.col("smart_meters") / F.col("substations"), 2)))
            .withColumn("peak_shortage_pct", F.when(F.col("peak_demand_mw") > 0, F.round(F.col("shortage_mw") / F.col("peak_demand_mw") * 100, 2)))
        )

        g_state = g_state.cache()

        # 6. gold_executive_summary_fy (8 rows — ratio of sums for national RE share)
        exec_dc = g_fin.groupBy("financial_year").agg(
            F.countDistinct("discom_id").alias("discom_count"),
            F.round(F.avg("abr_per_unit"), 2).alias("avg_abr"),
            F.round(F.avg("acos_per_unit"), 2).alias("avg_acos"),
            F.round(F.avg("abr_acos_gap"), 2).alias("avg_abr_acos_gap"),
            F.sum(F.col("is_cost_reflective").cast("int")).alias("cost_reflective_discom_count"),
            F.round(F.avg(F.col("tod_available").cast("double")) * 100, 2).alias("tod_adoption_pct"),
            F.round(F.avg(F.when(F.col("tod_available"), F.col("tod_score"))), 2).alias("avg_effective_tod_score"),
            F.sum("revenue_cr").alias("total_revenue_cr"),
            F.sum("expenses_cr").alias("total_expenses_cr"),
            F.sum("subsidy_received_cr").alias("total_subsidy_cr"),
            F.sum("profit_loss_cr").alias("total_profit_loss_cr"),
            F.sum("accumulated_debt_cr").alias("total_debt_cr"),
            F.round(F.avg("atc_loss_pct"), 2).alias("avg_atc_loss_pct"),
            F.round(F.avg("composite_stress_index"), 2).alias("avg_composite_stress_index"),
        )
        exec_st = g_state.groupBy("financial_year").agg(
            F.countDistinct("state_id").alias("state_count"),
            F.sum("total_capacity_mw").alias("total_capacity_mw"),
            F.sum("renewable_incl_hydro_mw").alias("total_re_incl_hydro_mw"),
            F.sum("total_generation_mwh").alias("total_generation_mwh"),
            F.sum("total_consumption_mu").alias("total_consumption_mu"),
            F.sum("shortage_mw").alias("total_shortage_mw"),
            F.sum(F.col("has_shortage").cast("int")).alias("states_with_peak_shortage"),
        ).withColumn(
            "national_re_capacity_share_pct",
            F.when(F.col("total_capacity_mw") > 0, F.round(F.col("total_re_incl_hydro_mw") / F.col("total_capacity_mw") * 100, 2)),
        )
        g_exec = exec_dc.join(exec_st, "financial_year", "inner").orderBy("financial_year")

        # Validate grains, numeric health, reconciliation, and domain spot checks
        outputs = [
            ("discom_financial_performance", g_fin, ["discom_id", "financial_year"], 496),
            ("consumer_cross_subsidy_matrix", g_cs, ["order_id", "category_name"], 1984),
            ("tod_adoption_analysis", g_tod, ["discom_id", "financial_year"], 496),
            ("billing_collection_kpis", g_bc, ["discom_id", "financial_year", "consumer_category"], 1984),
            ("state_energy_transition", g_state, ["state_id", "financial_year"], 256),
            ("executive_summary_fy", g_exec, ["financial_year"], 8),
        ]
        outputs = [
            (nm, df if nm in ("discom_financial_performance", "state_energy_transition") else df.cache(), keys, exp_n)
            for nm, df, keys, exp_n in outputs
        ]
        for nm, df, keys, exp_n in outputs:
            check_grain(df, keys, f"gold_{nm}")
            check_numeric_health(df, f"gold_{nm}")
            assert df.count() == exp_n, f"gold_{nm}: got {df.count()}, expected {exp_n}"

        check_sum_eq(g_fin, "revenue_cr", f_fin, "revenue_cr", "fin.revenue_cr")
        check_sum_eq(g_fin, "expenses_cr", f_fin, "expenses_cr", "fin.expenses_cr")
        check_sum_eq(g_fin, "profit_loss_cr", f_fin, "profit_loss_cr", "fin.profit_loss_cr")
        check_sum_eq(g_fin, "accumulated_debt_cr", f_fin, "accumulated_debt_cr", "fin.accumulated_debt_cr")
        check_sum_eq(g_state, "total_capacity_mw", f_cap, "total_capacity_mw", "state.total_capacity_mw")
        check_sum_eq(g_state, "total_generation_mwh", f_pg, "generation_mwh", "state.generation_mwh")
        check_sum_eq(g_state, "total_consumption_mu", f_ec, "consumption_mu", "state.consumption_mu")
        check_sum_eq(g_state, "shortage_mw", f_pe, "shortage_mw", "state.shortage_mw")
        check_sum_eq(g_exec, "total_revenue_cr", f_fin, "revenue_cr", "exec.total_revenue_cr")

        cr_ids = {r.order_id for r in g_fin.filter("is_cost_reflective").select("order_id").collect()}
        assert cr_ids == {"TO0248", "TO0480"}, f"Unexpected cost-reflective orders: {cr_ids}"
        tod_fy = {r.financial_year: r[1] for r in g_tod.filter("tod_available").groupBy("financial_year").count().collect()}
        assert tod_fy == EXPECTED_TOD_BY_FY, f"ToD FY mismatch: {tod_fy}"
        assert g_state.filter("state_id = 'ST32' AND discom_count = 0").count() == 8

        total = sum(write_gold(cfg, df, nm) for nm, df, _, _ in outputs)
        print(f"[GOLD] ALL 6 MARTS COMPLETE | TOTAL ROWS: {total} | RECONCILIATION PASSED")
    finally:
        try:
            spark.catalog.clearCache()
        finally:
            stop_spark_session(spark, cfg)


if __name__ == "__main__":
    main()
