"""Tests for dashboard chart builders, HTML integrity, and edge cases."""
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from dashboards.plotly_kpi_dashboard import (
    build_html_report,
    plot_abr_acos_gap,
    plot_billing_efficiency,
    plot_cross_subsidy,
    plot_executive_trends,
    plot_stress_vs_atc,
    plot_state_generation_mix,
    plot_tod_trends,
)


@pytest.fixture
def exec_pdf():
    rows = []
    for i, fy in enumerate(["FY17", "FY18", "FY19", "FY20", "FY21", "FY22", "FY23", "FY24"]):
        rows.append({
            "financial_year": fy,
            "discom_count": 62,
            "avg_abr": 6.5 + i * 0.1,
            "avg_acos": 7.0 + i * 0.08,
            "avg_abr_acos_gap": -0.5 + i * 0.02,
            "cost_reflective_discom_count": 2,
            "tod_adoption_pct": 29.0 + i * 3.0,
            "avg_effective_tod_score": 80.0 + i * 0.8,
            "national_re_capacity_share_pct": 45.0 + i * 1.2,
            "total_revenue_cr": 1000.0 + i * 10,
        })
    return pd.DataFrame(rows)


@pytest.fixture
def fin_fy():
    return pd.DataFrame([
        {
            "discom_id": "D1", "discom_name": "Alpha DISCOM", "discom_label": "Alpha (AA)",
            "state_name": "StateA", "state_code": "AA",
            "abr_per_unit": 7.0, "acos_per_unit": 6.8, "abr_acos_gap": 0.2,
            "cost_recovery_ratio_pct": 102.9, "atc_loss_pct": 12.0,
            "composite_stress_index": 30.0, "stress_band": "Moderate",
            "accumulated_debt_cr": 500.0, "net_margin_pct": 2.5, "financial_year": "FY24",
        },
        {
            "discom_id": "D2", "discom_name": "Beta DISCOM", "discom_label": "Beta (BB)",
            "state_name": "StateB", "state_code": "BB",
            "abr_per_unit": 6.0, "acos_per_unit": 7.0, "abr_acos_gap": -1.0,
            "cost_recovery_ratio_pct": 85.7, "atc_loss_pct": 25.0,
            "composite_stress_index": 70.0, "stress_band": "Critical",
            "accumulated_debt_cr": 0.0, "net_margin_pct": -10.0, "financial_year": "FY24",
        },
    ])


def _assert_no_nan_inf(fig):
    """Recursively scan figure JSON for NaN/Infinity."""
    fig_json = fig.to_json()
    assert "NaN" not in fig_json, "Figure JSON contains NaN"
    assert "Infinity" not in fig_json, "Figure JSON contains Infinity"


def test_plot_executive_trends_dual_axis(exec_pdf):
    fig = plot_executive_trends(exec_pdf)
    _assert_no_nan_inf(fig)
    y2 = fig.layout.yaxis2
    assert y2.range == (0, 100) or list(y2.range) == [0, 100]
    assert y2.tickmode == "linear"
    assert y2.dtick == 25


def test_plot_abr_acos_gap_chart(fin_fy):
    fig = plot_abr_acos_gap(fin_fy)
    _assert_no_nan_inf(fig)
    # x-axis on top side for readability
    assert fig.layout.xaxis.side == "top"


def test_plot_stress_vs_atc_zero_debt_bubble(fin_fy):
    # Beta has 0 debt: bubble should be clipped to 1.0, not 0/negative
    fig = plot_stress_vs_atc(fin_fy, "FY24")
    _assert_no_nan_inf(fig)
    sizes = []
    for tr in fig.data:
        if tr.marker.size is not None:
            sizes.extend(list(np.atleast_1d(tr.marker.size)))
    assert all(s > 0 for s in sizes), f"Non-positive bubble sizes found: {sizes}"


def test_plot_cross_subsidy_roles():
    cs = pd.DataFrame([
        {"category_name": "Agricultural", "cross_subsidy_pct": -60.0, "tariff_slab_rs_kwh": 2.0},
        {"category_name": "Industrial", "cross_subsidy_pct": 20.0, "tariff_slab_rs_kwh": 8.0},
    ])
    fig = plot_cross_subsidy(cs, "FY24")
    _assert_no_nan_inf(fig)


def test_plot_tod_trends_dual_axis(exec_pdf):
    fig = plot_tod_trends(exec_pdf)
    _assert_no_nan_inf(fig)
    assert list(fig.layout.yaxis2.range) == [0, 100]
    assert fig.layout.yaxis2.dtick == 25


def test_plot_billing_efficiency(bc_rows=None):
    bc = pd.DataFrame([
        {"consumer_category": "Domestic", "collection_efficiency_pct": 90.0, "event_id": "e1"},
        {"consumer_category": "Agricultural", "collection_efficiency_pct": 70.0, "event_id": "e2"},
    ])
    fig = plot_billing_efficiency(bc, "FY24")
    _assert_no_nan_inf(fig)


def test_plot_state_generation_mix_st32_label():
    state = pd.DataFrame([
        {
            "state_name": "Chandigarh", "discom_count": 0, "total_generation_mwh": 1000.0,
            "gen_mwh_coal": 0.0, "gen_mwh_hydro": 500.0, "gen_mwh_solar": 300.0,
            "gen_mwh_wind": 0.0, "gen_mwh_gas": 0.0, "gen_mwh_biomass": 200.0, "gen_mwh_nuclear": 0.0,
        },
        {
            "state_name": "Maharashtra", "discom_count": 2, "total_generation_mwh": 5000.0,
            "gen_mwh_coal": 3000.0, "gen_mwh_hydro": 500.0, "gen_mwh_solar": 800.0,
            "gen_mwh_wind": 400.0, "gen_mwh_gas": 100.0, "gen_mwh_biomass": 200.0, "gen_mwh_nuclear": 0.0,
        },
    ])
    fig = plot_state_generation_mix(state, "FY24")
    _assert_no_nan_inf(fig)
    y_labels = list(fig.data[0].y)
    assert any("Chandigarh" in lbl and "no DISCOM" in lbl for lbl in y_labels), \
        f"ST32 labeling missing: {y_labels}"


def _make_tables(exec_pdf, fin_fy):
    cs = pd.DataFrame([
        {"category_name": "Agricultural", "cross_subsidy_pct": -60.0, "tariff_slab_rs_kwh": 2.0, "financial_year": "FY24"},
        {"category_name": "Industrial", "cross_subsidy_pct": 20.0, "tariff_slab_rs_kwh": 8.0, "financial_year": "FY24"},
    ])
    bc = pd.DataFrame([
        {"consumer_category": "Domestic", "collection_efficiency_pct": 90.0, "event_id": "e1", "financial_year": "FY24"},
        {"consumer_category": "Agricultural", "collection_efficiency_pct": 70.0, "event_id": "e2", "financial_year": "FY24"},
    ])
    state = pd.DataFrame([
        {
            "state_name": "Chandigarh", "discom_count": 0, "total_generation_mwh": 1000.0,
            "gen_mwh_coal": 0.0, "gen_mwh_hydro": 500.0, "gen_mwh_solar": 300.0,
            "gen_mwh_wind": 0.0, "gen_mwh_gas": 0.0, "gen_mwh_biomass": 200.0, "gen_mwh_nuclear": 0.0,
            "financial_year": "FY24",
        },
    ])
    tod = pd.DataFrame([
        {"tod_available": True, "financial_year": "FY24"},
        {"tod_available": False, "financial_year": "FY24"},
    ])
    return {
        "executive_summary_fy": exec_pdf,
        "discom_financial_performance": fin_fy,
        "consumer_cross_subsidy_matrix": cs,
        "billing_collection_kpis": bc,
        "state_energy_transition": state,
        "tod_adoption_analysis": tod,
    }


def test_build_html_report_cdn_mode(exec_pdf, fin_fy, tmp_path):
    tables = _make_tables(exec_pdf, fin_fy)
    out = tmp_path / "dash_cdn.html"
    build_html_report(tables, out, fy="FY24", offline=False)
    html = out.read_text(encoding="utf-8")
    assert out.exists()
    assert "cdn.plot.ly" in html, "CDN build should reference cdn.plot.ly"
    assert "<!doctype html>" in html
    # KPI parity with fixture values (real data parity asserted in build test below)
    assert "-0.36 Rs/kWh" in html  # avg_abr_acos_gap for FY24 fixture = -0.5 + 7*0.02 = -0.36
    assert "2 / 62" in html
    assert "50.0%" in html  # tod_adoption_pct FY24 = 29 + 21 = 50.0
    assert "85.6 / 100" in html  # avg_effective_tod_score FY24 = 80 + 5.6


def test_build_html_report_offline_mode(exec_pdf, fin_fy, tmp_path):
    tables = _make_tables(exec_pdf, fin_fy)
    out = tmp_path / "dash_offline.html"
    build_html_report(tables, out, fy="FY24", offline=True)
    html = out.read_text(encoding="utf-8")
    assert out.exists()
    assert "<!doctype html>" in html
    # Offline build must NOT include CDN script tag; Plotly.js is embedded inline
    assert "cdn.plot.ly/plotly-" not in html, "Offline build must not reference Plotly CDN script"
    # Offline build must have zero external script src tags (no <script src=...>)
    import re
    assert not re.search(r"<script\b[^>]*\bsrc\s*=", html, re.IGNORECASE), "Offline build must not contain external script tags"
    # Offline build should be large (embedded Plotly.js ~4.8 MB)
    assert len(html) > 1_000_000, f"Offline HTML too small: {len(html)} bytes"
    # KPI parity with fixture values
    assert "50.0%" in html
    assert "-0.36" in html


def test_build_html_report_kpi_parity(exec_pdf, fin_fy, tmp_path):
    tables = _make_tables(exec_pdf, fin_fy)
    out = tmp_path / "dash_kpi.html"
    build_html_report(tables, out, fy="FY24")
    html = out.read_text(encoding="utf-8")
    # 5 KPI cards present
    assert html.count('class="kpi"') == 5
    # FY24 fixture values
    assert "-0.36 Rs/kWh" in html  # avg_abr_acos_gap for FY24 fixture = -0.5 + 7*0.02 = -0.36
    assert "2 / 62" in html
    assert "50.0%" in html  # tod_adoption_pct FY24 = 29 + 21 = 50.0
    assert "85.6 / 100" in html  # avg_effective_tod_score FY24 = 80 + 5.6


def test_build_html_report_fy_fallback(exec_pdf, fin_fy, tmp_path):
    tables = _make_tables(exec_pdf, fin_fy)
    out = tmp_path / "dash_fy.html"
    # Request a nonexistent FY; should fall back to last available (FY24)
    result = build_html_report(tables, out, fy="FY99")
    html = out.read_text(encoding="utf-8")
    assert "(FY24)" in html


def test_build_html_report_no_nan_inf_in_html(exec_pdf, fin_fy, tmp_path):
    tables = _make_tables(exec_pdf, fin_fy)
    out = tmp_path / "dash_nan.html"
    build_html_report(tables, out, fy="FY24")
    html = out.read_text(encoding="utf-8")
    # NaN/Infinity can only appear inside plotly JSON as bare tokens
    assert not re.search(r"\bNaN\b", html), "HTML contains bare NaN"
    assert not re.search(r"\bInfinity\b", html), "HTML contains bare Infinity"
