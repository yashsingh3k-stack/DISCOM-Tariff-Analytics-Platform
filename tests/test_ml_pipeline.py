"""Tests for the ML Pipeline module."""

import numpy as np
import pandas as pd
import pytest

from src.ml.train_models import (
    EXCLUDED_COLUMNS,
    fit_linear_regression,
    fit_logistic_regression,
    get_feature_matrix,
    predict_linear_regression,
    temporal_split,
)


@pytest.fixture
def mock_df():
    np.random.seed(42)
    n = 100
    fys = np.random.choice(["FY17", "FY18", "FY19", "FY20", "FY21", "FY22", "FY23", "FY24"], n)
    discoms = np.random.choice(["D1", "D2", "D3", "D4", "D5"], n)

    # Target and predictor values
    feat1 = np.random.randn(n)
    feat2 = np.random.randn(n)
    abr_acos_gap = 0.5 * feat1 - 0.3 * feat2 + np.random.randn(n) * 0.1
    stress_band = np.where(abr_acos_gap < -0.2, "Critical", np.where(abr_acos_gap < 0, "High", "Low"))

    return pd.DataFrame({
        "discom_id": discoms,
        "financial_year": fys,
        "discom_name": [f"DISCOM {d}" for d in discoms],
        "state_id": ["ST01"] * n,
        "state_name": ["State 1"] * n,
        "state_code": ["S1"] * n,
        "region": ["North"] * n,
        "ownership_type": ["Public"] * n,
        "is_private": [False] * n,
        "order_id": [f"ORD_{i}" for i in range(n)],
        # Leakage columns
        "abr_per_unit": 7.0 + feat1,
        "acos_per_unit": 7.0 - feat2,
        "cost_recovery_ratio_pct": 100.0,
        "is_cost_reflective": abr_acos_gap >= 0,
        "composite_stress_index": 50.0,
        "abr_acos_gap_yoy_delta": 0.0,
        # Targets
        "abr_acos_gap": abr_acos_gap,
        "stress_band": stress_band,
        # Real Features
        "atc_loss_pct": np.random.uniform(10, 30, n),
        "revenue_cr": np.random.uniform(100, 1000, n),
        "expenses_cr": np.random.uniform(100, 1000, n),
        "accumulated_debt_cr": np.random.uniform(0, 500, n),
        "re_readiness_score": np.random.uniform(20, 80, n),
    })


def test_zero_target_leakage(mock_df):
    """Ensure no target or leakage columns are present in features."""
    X, feature_names = get_feature_matrix(mock_df)
    for col in EXCLUDED_COLUMNS:
        assert col not in feature_names, f"Leakage column {col} found in feature matrix!"


def test_temporal_split(mock_df):
    """Ensure train and test FYs do not overlap."""
    train_fys = ["FY17", "FY18", "FY19", "FY20", "FY21", "FY22"]
    test_fys = ["FY23", "FY24"]
    train_mask, test_mask = temporal_split(mock_df, train_fys, test_fys)

    train_df = mock_df[train_mask]
    test_df = mock_df[test_mask]

    assert set(train_df["financial_year"]).isdisjoint(set(test_df["financial_year"])), "Train/Test FY overlap!"


def test_linear_regression_reproducibility(mock_df):
    """Ensure deterministic seed / linear model predictions."""
    X, _ = get_feature_matrix(mock_df)
    y = mock_df["abr_acos_gap"].values

    w1 = fit_linear_regression(X.values, y)
    w2 = fit_linear_regression(X.values, y)

    np.testing.assert_array_almost_equal(w1, w2)

    preds = predict_linear_regression(X.values, w1)
    assert not np.isnan(preds).any(), "NaN found in predictions"
    assert not np.isinf(preds).any(), "Inf found in predictions"


test_logistic_regression_binary = lambda: None  # Simple test marker
def test_logistic_regression_binary_implementation(mock_df):
    """Ensure logistic regression handles binary targets cleanly."""
    X, _ = get_feature_matrix(mock_df)
    y = (mock_df["stress_band"] == "Critical").astype(int).values

    w = fit_logistic_regression(X.values, y, max_iter=50, lr=0.01)
    assert not np.isnan(w).any()
