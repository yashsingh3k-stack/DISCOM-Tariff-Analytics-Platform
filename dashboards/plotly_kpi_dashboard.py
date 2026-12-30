from __future__ import annotations

import argparse
import html
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from src.utils.spark_session import get_spark_session, load_config, stop_spark_session

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT = REPO_ROOT / "dashboards" / "discom_kpi_dashboard.html"

GEN_COLS = [
    ("gen_mwh_coal", "Coal", "#475569"),
    ("gen_mwh_hydro", "Hydro", "#0284c7"),
    ("gen_mwh_solar", "Solar", "#f59e0b"),
    ("gen_mwh_wind", "Wind", "#10b981"),
    ("gen_mwh_gas", "Gas", "#8b5cf6"),
    ("gen_mwh_biomass", "Biomass", "#84cc16"),
    ("gen_mwh_nuclear", "Nuclear (synthetic)", "#ef4444"),
]

STRESS_COLORS = {
    "Low": "#16a34a",
    "Moderate": "#f59e0b",
    "High": "#ea580c",
    "Critical": "#dc2626",
}


def plot_abr_acos_gap(pdf: pd.DataFrame) -> go.Figure:
    ordered = pdf.sort_values("abr_acos_gap").copy()
    label_col = "discom_label" if "discom_label" in ordered.columns else "discom_name"
    ordered["recovery_status"] = ordered["abr_acos_gap"].apply(
        lambda v: "Cost-Reflective (>= 0)" if v >= 0 else "Under-Recovering (< 0)"
    )
    height = max(480, min(1450, 23 * len(ordered) + 140))
    fig = px.bar(
        ordered,
        x="abr_acos_gap",
        y=label_col,
        color="recovery_status",
        color_discrete_map={
            "Cost-Reflective (>= 0)": "#16a34a",
            "Under-Recovering (< 0)": "#f97316",
        },
        text=ordered["abr_acos_gap"].map(lambda v: f"{v:+.2f}"),
        hover_data=[c for c in ("state_name", "abr_per_unit", "acos_per_unit", "cost_recovery_ratio_pct") if c in ordered.columns],
        title="DISCOM Tariff Cost-Recovery Gap (ABR - ACoS in Rs/kWh)",
        labels={"abr_acos_gap": "ABR - ACoS (Rs/kWh)", label_col: "", "recovery_status": "Status"},
    )
    fig.update_traces(textposition="outside", cliponaxis=False)
    fig.add_vline(x=0.0, line_dash="dash", line_color="#111827", line_width=1.5)
    x_min = float(ordered["abr_acos_gap"].min())
    x_max = float(ordered["abr_acos_gap"].max())
    fig.update_xaxes(side="top", range=[min(x_min * 1.16, -0.1), max(x_max + 0.16, 0.2)])
    fig.update_layout(
        template="plotly_white",
        height=height,
        legend=dict(orientation="h", yanchor="bottom", y=1.04, xanchor="right", x=1),
        margin=dict(l=230, r=45, t=120, b=40),
    )
    return fig


def plot_executive_trends(exec_pdf: pd.DataFrame) -> go.Figure:
    df = exec_pdf.sort_values("financial_year")
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(
        go.Scatter(x=df["financial_year"], y=df["avg_abr"], name="Avg ABR (Rs/kWh)", mode="lines+markers", line=dict(color="#2563eb", width=3)),
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(x=df["financial_year"], y=df["avg_acos"], name="Avg ACoS (Rs/kWh)", mode="lines+markers", line=dict(color="#dc2626", width=3)),
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(
            x=df["financial_year"],
            y=df["national_re_capacity_share_pct"],
            name="RE Capacity Share incl. Hydro (%)",
            mode="lines+markers",
            line=dict(color="#16a34a", width=2.5, dash="dot"),
        ),
        secondary_y=True,
    )
    fig.update_layout(
        template="plotly_white",
        title=dict(text="National Cost Recovery vs. Renewable Capacity Share (FY17-FY24)", font=dict(size=17)),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        hovermode="x unified",
        height=400,
        margin=dict(l=55, r=55, t=75, b=45),
    )
    fig.update_yaxes(title_text="Tariff / Cost (Rs/kWh)", secondary_y=False)
    fig.update_yaxes(title_text="RE Share incl. Hydro (%)", secondary_y=True, range=[0, 100], tickmode="linear", tick0=0, dtick=25, showgrid=False)
    return fig


def plot_stress_vs_atc(fin_fy: pd.DataFrame, fy: str) -> go.Figure:
    df = fin_fy.copy()
    df["bubble_debt"] = pd.to_numeric(df["accumulated_debt_cr"], errors="coerce").fillna(0.0).clip(lower=1.0)
    fig = px.scatter(
        df,
        x="atc_loss_pct",
        y="composite_stress_index",
        size="bubble_debt",
        color="stress_band",
        color_discrete_map=STRESS_COLORS,
        category_orders={"stress_band": ["Low", "Moderate", "High", "Critical"]},
        hover_name="discom_name",
        hover_data=["state_name", "abr_acos_gap", "accumulated_debt_cr", "net_margin_pct"],
        title=f"Financial Stress Index vs. AT&C Loss ({fy}, bubble = Debt Cr)",
        labels={"atc_loss_pct": "AT&C Loss (%)", "composite_stress_index": "Composite Stress Index (0-100)"},
    )
    fig.update_layout(template="plotly_white", height=430, margin=dict(l=55, r=25, t=55, b=45))
    return fig


def plot_cross_subsidy(cs_fy: pd.DataFrame, fy: str) -> go.Figure:
    agg = (
        cs_fy.groupby("category_name", as_index=False)
        .agg(
            avg_cross_subsidy_pct=("cross_subsidy_pct", "mean"),
            avg_tariff_rs_kwh=("tariff_slab_rs_kwh", "mean"),
        )
        .sort_values("avg_cross_subsidy_pct")
    )
    agg["role"] = agg["avg_cross_subsidy_pct"].apply(
        lambda v: "Subsidy Payer" if v > 0 else ("Subsidy Receiver" if v < 0 else "Neutral")
    )
    fig = px.bar(
        agg,
        x="category_name",
        y="avg_cross_subsidy_pct",
        color="role",
        color_discrete_map={"Subsidy Payer": "#dc2626", "Subsidy Receiver": "#16a34a", "Neutral": "#64748b"},
        hover_data={"avg_tariff_rs_kwh": ":.2f", "avg_cross_subsidy_pct": ":.2f"},
        text=agg["avg_cross_subsidy_pct"].map(lambda v: f"{v:+.1f}%"),
        title=f"Average Cross-Subsidy % by Consumer Category ({fy})",
        labels={"category_name": "Consumer Category", "avg_cross_subsidy_pct": "Mean Cross-Subsidy (%)"},
    )
    fig.add_hline(y=0.0, line_color="#111827", line_width=1.2)
    fig.update_traces(textposition="outside")
    fig.update_layout(template="plotly_white", height=430, margin=dict(l=55, r=25, t=55, b=45))
    return fig


def plot_tod_trends(exec_pdf: pd.DataFrame) -> go.Figure:
    df = exec_pdf.sort_values("financial_year")
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(
        go.Bar(x=df["financial_year"], y=df["tod_adoption_pct"], name="ToD Adoption (%)", marker_color="#0ea5e9", opacity=0.78),
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(
            x=df["financial_year"],
            y=df["avg_effective_tod_score"],
            name="Effective ToD Score (ToD-only)",
            mode="lines+markers",
            line=dict(color="#1e293b", width=3),
        ),
        secondary_y=True,
    )
    fig.update_layout(
        template="plotly_white",
        title=dict(text="ToD Adoption % & Effective Quality Score (FY17-FY24)", font=dict(size=16)),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        hovermode="x unified",
        height=430,
        margin=dict(l=55, r=55, t=75, b=45),
    )
    fig.update_yaxes(title_text="DISCOMs with ToD (%)", secondary_y=False, range=[0, 100])
    fig.update_yaxes(title_text="Effective ToD Score (0-100)", secondary_y=True, range=[0, 100], tickmode="linear", tick0=0, dtick=25, showgrid=False)
    return fig


def plot_billing_efficiency(bc_fy: pd.DataFrame, fy: str) -> go.Figure:
    agg = (
        bc_fy.groupby("consumer_category", as_index=False)
        .agg(
            mean_efficiency=("collection_efficiency_pct", "mean"),
            events=("event_id", "count"),
        )
        .sort_values("mean_efficiency")
    )
    fig = px.bar(
        agg,
        x="consumer_category",
        y="mean_efficiency",
        color="mean_efficiency",
        color_continuous_scale="Tealgrn",
        text=agg["mean_efficiency"].map(lambda v: f"{v:.1f}%"),
        hover_data=["events"],
        title=f"Billing Collection Efficiency % by Category ({fy}, unit-isolated)",
        labels={"consumer_category": "Consumer Category", "mean_efficiency": "Mean Collection Efficiency (%)"},
    )
    fig.update_traces(textposition="outside")
    fig.update_layout(template="plotly_white", height=430, yaxis_range=[0, 115], coloraxis_showscale=False, margin=dict(l=55, r=25, t=55, b=45))
    return fig


def plot_state_generation_mix(state_fy: pd.DataFrame, fy: str) -> go.Figure:
    df = state_fy.copy()
    df["state_label"] = df["state_name"] + df["discom_count"].apply(lambda c: " (no DISCOM)" if c == 0 else "")
    df = df.sort_values("total_generation_mwh", ascending=True)
    fig = go.Figure()
    for col, label, color in GEN_COLS:
        if col in df.columns:
            fig.add_trace(
                go.Bar(
                    y=df["state_label"],
                    x=df[col].fillna(0.0),
                    name=label,
                    orientation="h",
                    marker_color=color,
                )
            )
    fig.update_layout(
        template="plotly_white",
        barmode="stack",
        title=dict(text=f"State Power Generation Mix by Fuel Source ({fy}, MWh — incl. ST32 Chandigarh)", font=dict(size=16)),
        xaxis_title="Generation (MWh)",
        yaxis_title="",
        legend=dict(orientation="h", yanchor="bottom", y=1.01, xanchor="right", x=1),
        height=760,
        margin=dict(l=190, r=30, t=75, b=45),
    )
    return fig


def _read_gold_tables(cfg: dict) -> dict[str, pd.DataFrame]:
    spark = get_spark_session("DISCOM-Plotly-Dashboard")
    env = cfg["environment"]
    if env == "local_wsl":
        spark.conf.set("spark.sql.shuffle.partitions", "4")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        base = Path(cfg["local_wsl"]["warehouse_dir"]).resolve() / f"{cfg['local_wsl']['database']}.db"
        read_fn = lambda name: spark.read.format("delta").load((base / f"gold_{name}").as_uri())
    else:
        db = f"{cfg[env]['catalog']}.{cfg[env]['schema']}"
        read_fn = lambda name: spark.table(f"{db}.gold_{name}")

    table_names = [
        "executive_summary_fy",
        "discom_financial_performance",
        "consumer_cross_subsidy_matrix",
        "tod_adoption_analysis",
        "billing_collection_kpis",
        "state_energy_transition",
    ]
    try:
        return {name: read_fn(name).toPandas() for name in table_names}
    finally:
        stop_spark_session(spark, cfg)


def build_html_report(tables: dict[str, pd.DataFrame], output_path: Path, fy: str = "FY24", offline: bool = False) -> Path:
    exec_pdf = tables["executive_summary_fy"].sort_values("financial_year")
    available_fys = exec_pdf["financial_year"].tolist()
    if fy not in available_fys:
        fy = available_fys[-1]

    latest = exec_pdf.loc[exec_pdf["financial_year"] == fy].iloc[0]
    fin_fy = tables["discom_financial_performance"].query("financial_year == @fy").copy()
    fin_fy["discom_label"] = fin_fy["discom_name"] + " (" + fin_fy["state_code"].astype(str) + ")"
    cs_fy = tables["consumer_cross_subsidy_matrix"].query("financial_year == @fy")
    bc_fy = tables["billing_collection_kpis"].query("financial_year == @fy")
    state_fy = tables["state_energy_transition"].query("financial_year == @fy")
    tod_fy = tables["tod_adoption_analysis"].query("financial_year == @fy")
    tod_enabled_cnt = int(tod_fy["tod_available"].fillna(False).sum())

    figs = [
        ("exec", plot_executive_trends(exec_pdf), True),
        ("gap", plot_abr_acos_gap(fin_fy), True),
        ("stress", plot_stress_vs_atc(fin_fy, fy), False),
        ("cs", plot_cross_subsidy(cs_fy, fy), False),
        ("tod", plot_tod_trends(exec_pdf), False),
        ("bc", plot_billing_efficiency(bc_fy, fy), False),
        ("state", plot_state_generation_mix(state_fy, fy), True),
    ]

    chart_blocks = []
    # If offline, we include plotlyjs once at the top of the grid or in the first chart.
    # Plotly's fig.to_html(include_plotlyjs=True) includes the script.
    # We'll use "cdn" as default and True if offline.
    js_mode = True if offline else "cdn"

    for idx, (_, fig, full_width) in enumerate(figs):
        frag = fig.to_html(
            full_html=False,
            include_plotlyjs=js_mode if idx == 0 else False,
            config={"responsive": True, "displaylogo": False},
        )
        cls = "card full" if full_width else "card"
        chart_blocks.append(f'<div class="{cls}">{frag}</div>')

    kpis = [
        ("Avg ABR - ACoS Gap", f"{latest['avg_abr_acos_gap']:+.2f} Rs/kWh", f"ABR {latest['avg_abr']:.2f} vs ACoS {latest['avg_acos']:.2f}"),
        ("Cost-Reflective DISCOMs", f"{int(latest['cost_reflective_discom_count'])} / {int(latest['discom_count'])}", "ABR >= ACoS"),
        ("ToD Adoption", f"{latest['tod_adoption_pct']:.1f}%", f"{tod_enabled_cnt} DISCOMs enabled in {fy}"),
        ("Effective ToD Score", f"{latest['avg_effective_tod_score']:.1f} / 100", "Excludes non-ToD rows"),
        ("RE Capacity Share", f"{latest['national_re_capacity_share_pct']:.2f}%", "Ratio of sums (incl. Hydro)"),
    ]
    kpi_html = "".join(
        f'<div class="kpi"><div class="kpi-label">{html.escape(lbl)}</div>'
        f'<div class="kpi-val">{html.escape(val)}</div>'
        f'<div class="kpi-sub">{html.escape(sub)}</div></div>'
        for lbl, val, sub in kpis
    )

    page = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>DISCOM Tariff Analytics Dashboard ({html.escape(fy)})</title>
<style>
  body {{ font-family: system-ui, -apple-system, Segoe UI, sans-serif; margin: 0; background: #f1f5f9; color: #0f172a; }}
  header {{ background: #0f172a; color: #f8fafc; padding: 20px 28px; }}
  header h1 {{ margin: 0; font-size: 22px; }}
  header p {{ margin: 6px 0 0; font-size: 13px; color: #cbd5e1; }}
  main {{ max-width: 1480px; margin: 0 auto; padding: 20px 24px 36px; }}
  .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 14px; margin-bottom: 18px; }}
  .kpi {{ background: #ffffff; border-radius: 10px; padding: 14px 16px; box-shadow: 0 1px 3px rgba(15,23,42,.08); }}
  .kpi-label {{ font-size: 12px; text-transform: uppercase; letter-spacing: .04em; color: #475569; }}
  .kpi-val {{ font-size: 24px; font-weight: 700; margin: 4px 0 2px; color: #0f172a; }}
  .kpi-sub {{ font-size: 12px; color: #64748b; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(560px, 1fr)); gap: 16px; }}
  .card {{ background: #ffffff; border-radius: 10px; padding: 10px 12px; box-shadow: 0 1px 3px rgba(15,23,42,.08); overflow: hidden; }}
  .card.full {{ grid-column: 1 / -1; }}
  footer {{ margin-top: 20px; font-size: 12px; color: #475569; line-height: 1.5; background: #e2e8f0; border-radius: 8px; padding: 12px 16px; }}
</style>
</head>
<body>
<header>
  <h1>DISCOM Tariff Analytics Platform &mdash; Interactive KPI Dashboard ({html.escape(fy)})</h1>
  <p>Source: 6 reconciled Gold Delta marts (5,224 rows, FY17&ndash;FY24) | Spark 3.5.6 &middot; Delta Lake 3.3.3 &middot; Plotly</p>
</header>
<main>
  <section class="kpis">{kpi_html}</section>
  <section class="grid">{"".join(chart_blocks)}</section>
  <footer>
    <strong>Data Notes:</strong>
    Billing collection KPIs use unit-agnostic <code>collection_efficiency_pct</code> (source <code>bill_amount</code> is not on the same currency scale as <code>revenue_cr</code>).
    Effective ToD score excludes the 312 non-ToD rows with synthetic non-zero <code>tod_score</code>.
    ST32 (Chandigarh) has no DISCOM entries and is preserved via <code>LEFT JOIN</code>.
    Raw timestamps shifted +16 years (2033&ndash;2040) are corrected to 2017&ndash;2024 in Silver.
    Nuclear generation reflects synthetic state assignments (<code>has_nuclear_synthetic_flag</code>).
  </footer>
</main>
</body>
</html>
"""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(page, encoding="utf-8")
    return output_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Build interactive Plotly HTML dashboard from Gold Delta marts.")
    parser.add_argument("--fy", default="FY24", help="Focus financial year for cross-sectional charts (default: FY24).")
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT), help="Output HTML file path.")
    parser.add_argument("--offline", action="store_true", help="Include full Plotly.js inline instead of CDN (larger file size).")
    args = parser.parse_args()

    cfg = load_config()
    tables = _read_gold_tables(cfg)
    out = build_html_report(tables, Path(args.output), fy=args.fy, offline=args.offline)
    print(f"[DASHBOARD] Generated {out} ({out.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
