"""
DISCOM Tariff Analytics - Machine Learning Pipeline
Trains regression model (abr_acos_gap) and classification model (stress_band)
with strict target leakage prevention, temporal holdout + group splits,
and baseline comparisons.
"""

import json
from pathlib import Path
import numpy as np
import pandas as pd
from src.utils.spark_session import get_spark_session, load_config, stop_spark_session

REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_DIR = REPO_ROOT / "outputs" / "ml"

# Columns to strictly exclude from features to prevent target leakage
EXCLUDED_COLUMNS = [
    # Primary identifiers & metadata
    "discom_id", "financial_year", "discom_name", "state_id", "state_name",
    "state_code", "region", "ownership_type", "is_private", "order_id",
    # Dates - not features for ML
    "order_date",
    # Target-derived or direct leakage columns for regression (abr_acos_gap)
    "abr_per_unit", "acos_per_unit", "cost_recovery_ratio_pct", "is_cost_reflective",
    "abr_acos_gap", "abr_acos_gap_yoy_delta",
    # Reform sub-scores: components of composite_stress_index (which defines stress_band)
    "abr_acos_score", "fixed_cost_score", "tod_score", "td_loss_score", "re_readiness_score",
    # Target-derived or direct leakage columns for classification (stress_band)
    "composite_stress_index", "stress_band",
    # Service rating is nominal categorical, not ordinal - exclude
    "service_rating",
]


def load_data(cfg: dict) -> pd.DataFrame:
    """Load gold discom_financial_performance dataset."""
    spark = get_spark_session("DISCOM-ML-Train")
    try:
        env = cfg["environment"]
        if env == "local_wsl":
            base = Path(cfg["local_wsl"]["warehouse_dir"]).resolve() / f"{cfg['local_wsl']['database']}.db"
            df = spark.read.format("delta").load((base / "gold_discom_financial_performance").as_uri())
        else:
            db = f"{cfg[env]['catalog']}.{cfg[env]['schema']}"
            df = spark.table(f"{db}.gold_discom_financial_performance")

        pdf = df.toPandas()
    finally:
        stop_spark_session(spark, cfg)
    return pdf


def get_feature_matrix(df: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    """Extract and prepare feature matrix with strict leakage exclusion."""
    feature_cols = [c for c in df.columns if c not in EXCLUDED_COLUMNS]
    X = df[feature_cols].copy()

    # Convert bool columns to float
    for col in X.columns:
        if str(X[col].dtype) == 'bool':
            X[col] = X[col].astype(float)

    # Cast any remaining object/Decimal columns to float (e.g., Spark Decimal -> Python float)
    for col in X.columns:
        if X[col].dtype == 'object':
            X[col] = pd.to_numeric(X[col], errors='coerce')

    # Handle NaN/Inf in numeric columns - replace with NaN
    for col in X.columns:
        if pd.api.types.is_numeric_dtype(X[col]):
            # Replace Inf/-Inf with NaN
            X[col] = X[col].replace([np.inf, -np.inf], np.nan)

    # Assert all feature columns are numeric (no stray object/date/string columns)
    non_numeric = [c for c in X.columns if not pd.api.types.is_numeric_dtype(X[c])]
    assert not non_numeric, f"Non-numeric feature columns remain: {non_numeric}"

    return X, feature_cols


class MedianImputer:
    """Median imputer that fits on train data only to prevent leakage."""

    def __init__(self):
        self.medians_ = {}

    def fit(self, X: pd.DataFrame):
        for col in X.columns:
            if pd.api.types.is_numeric_dtype(X[col]):
                median_val = X[col].median()
                # Guard all-NaN columns: if median is NaN, drop column or use 0
                self.medians_[col] = 0.0 if pd.isna(median_val) else median_val
            else:
                self.medians_[col] = 0.0
        return self

    def transform(self, X: pd.DataFrame) -> pd.DataFrame:
        X = X.copy()
        for col in X.columns:
            if col in self.medians_:
                if pd.api.types.is_numeric_dtype(X[col]):
                    X[col] = X[col].fillna(self.medians_[col])
        return X

    def fit_transform(self, X: pd.DataFrame) -> pd.DataFrame:
        self.fit(X)
        return self.transform(X)


class StandardScaler:
    """Standard scaler (fit on train, transform test) to prevent leakage."""

    def __init__(self):
        self.means_ = {}
        self.stds_ = {}

    def fit(self, X: pd.DataFrame):
        for col in X.columns:
            if pd.api.types.is_numeric_dtype(X[col]):
                mean_val = X[col].mean()
                std_val = X[col].std()
                # Guard all-NaN/constant columns: if mean/std is NaN or std is 0, use 0/1.0
                self.means_[col] = 0.0 if pd.isna(mean_val) else mean_val
                self.stds_[col] = 1.0 if pd.isna(std_val) or std_val == 0 else std_val
            else:
                self.means_[col] = 0.0
                self.stds_[col] = 1.0
        return self

    def transform(self, X: pd.DataFrame) -> pd.DataFrame:
        X = X.copy()
        for col in X.columns:
            if col in self.means_:
                if pd.api.types.is_numeric_dtype(X[col]):
                    X[col] = (X[col] - self.means_[col]) / self.stds_[col]
        return X

    def fit_transform(self, X: pd.DataFrame) -> pd.DataFrame:
        self.fit(X)
        return self.transform(X)


def temporal_split(df: pd.DataFrame, train_fys: list[str], test_fys: list[str]) -> tuple[pd.Series, pd.Series]:
    """Strict temporal holdout split (train FY17-FY22, test FY23-FY24)."""
    train_mask = df["financial_year"].isin(train_fys)
    test_mask = df["financial_year"].isin(test_fys)
    return train_mask, test_mask


def fit_linear_regression(X_train: np.ndarray, y_train: np.ndarray) -> np.ndarray:
    """Least squares linear regression weights (using lstsq for numerical stability)."""
    X_b = np.c_[np.ones((X_train.shape[0], 1)), X_train]
    weights, *_ = np.linalg.lstsq(X_b, y_train, rcond=None)
    return weights


def predict_linear_regression(X_test: np.ndarray, weights: np.ndarray) -> np.ndarray:
    """Predict using least squares linear regression weights."""
    X_b = np.c_[np.ones((X_test.shape[0], 1)), X_test]
    return X_b @ weights


def fit_logistic_regression(
    X_train: np.ndarray,
    y_train: np.ndarray,
    max_iter=500,
    lr=0.05,
    class_weight=None
) -> np.ndarray:
    """
    Binary logistic regression with optional class weighting.
    class_weight: dict {0: weight, 1: weight} or 'balanced' for auto.
    """
    n_samples, n_features = X_train.shape
    X_b = np.c_[np.ones((n_samples, 1)), X_train]

    # Compute class weights if 'balanced'
    if class_weight == 'balanced':
        n_pos = np.sum(y_train)
        n_neg = n_samples - n_pos
        weight_1 = n_samples / (2 * n_pos) if n_pos > 0 else 1.0
        weight_0 = n_samples / (2 * n_neg) if n_neg > 0 else 1.0
        sample_weights = np.where(y_train == 1, weight_1, weight_0)
    elif class_weight:
        sample_weights = np.where(y_train == 1, class_weight.get(1, 1.0), class_weight.get(0, 1.0))
    else:
        sample_weights = np.ones(n_samples)

    weights = np.zeros(n_features + 1)
    for _ in range(max_iter):
        scores = X_b @ weights
        probs = 1 / (1 + np.exp(-np.clip(scores, -20, 20)))
        # Weighted gradient
        grad = X_b.T @ (sample_weights * (probs - y_train)) / n_samples
        weights -= lr * grad
    return weights


def temporal_group_kfold(df: pd.DataFrame, n_splits=5):
    """
    GroupKFold by discom_id within training FYs (FY17-FY22).
    Returns list of (train_idx, val_idx) for cross-validation.
    """
    from sklearn.model_selection import GroupKFold
    # Only training FYs
    train_mask = df["financial_year"].isin(["FY17", "FY18", "FY19", "FY20", "FY21", "FY22"])
    train_df = df[train_mask].reset_index(drop=True)
    groups = train_df["discom_id"].values
    gkf = GroupKFold(n_splits=n_splits)
    return list(gkf.split(train_df, groups=groups))


def run_ml_pipeline(cfg: dict = None) -> dict:
    if cfg is None:
        cfg = load_config()

    df = load_data(cfg)
    X, feature_names = get_feature_matrix(df)

    # 1. Split
    train_fys = ["FY17", "FY18", "FY19", "FY20", "FY21", "FY22"]
    test_fys = ["FY23", "FY24"]
    train_mask, test_mask = temporal_split(df, train_fys, test_fys)

    # Median Imputer fits on train set only!
    imputer = MedianImputer()
    X_train_imp = imputer.fit_transform(X[train_mask])
    X_test_imp = imputer.transform(X[test_mask])

    # StandardScaler fits on train only!
    scaler = StandardScaler()
    X_train = scaler.fit_transform(X_train_imp)
    X_test = scaler.transform(X_test_imp)

    # 1. Regression Target: abr_acos_gap
    y_reg = df["abr_acos_gap"].values
    y_train_reg, y_test_reg = y_reg[train_mask], y_reg[test_mask]

    # Baseline: Dummy mean regressor
    dummy_pred_reg = np.full_like(y_test_reg, np.mean(y_train_reg))
    baseline_mae = float(np.mean(np.abs(y_test_reg - dummy_pred_reg)))
    baseline_rmse = float(np.sqrt(np.mean((y_test_reg - dummy_pred_reg) ** 2)))

    # Linear Regression Model
    weights_reg = fit_linear_regression(X_train.values, y_train_reg)
    preds_reg = predict_linear_regression(X_test.values, weights_reg)

    mae = float(np.mean(np.abs(y_test_reg - preds_reg)))
    rmse = float(np.sqrt(np.mean((y_test_reg - preds_reg) ** 2)))
    ss_res = np.sum((y_test_reg - preds_reg) ** 2)
    ss_tot = np.sum((y_test_reg - np.mean(y_test_reg)) ** 2)
    r2 = float(1 - (ss_res / ss_tot)) if ss_tot != 0 else 0.0

    # Feature Importances (Absolute weights on standardized X; y unstandardized)
    feature_imp = dict(zip(feature_names, [float(abs(w)) for w in weights_reg[1:]]))
    sorted_imp = dict(sorted(feature_imp.items(), key=lambda item: item[1], reverse=True))

    # 2. Classification Target: High/Critical Stress Band
    # Encode stress_band: High or Critical = 1, Low or Moderate = 0
    y_cls = df["stress_band"].apply(lambda s: 1 if s in ["High", "Critical"] else 0).values
    y_train_cls, y_test_cls = y_cls[train_mask], y_cls[test_mask]

    # Baseline: Most frequent class classifier
    most_frequent_class = int(np.bincount(y_train_cls).argmax())
    dummy_pred_cls = np.full_like(y_test_cls, most_frequent_class)
    baseline_acc = float(np.mean(y_test_cls == dummy_pred_cls))

    # Logistic Regression Classifier with class weighting
    weights_cls = fit_logistic_regression(
        X_train.values,
        y_train_cls,
        max_iter=1000,
        lr=0.1,
        class_weight='balanced'
    )
    X_b_test = np.c_[np.ones((X_test.shape[0], 1)), X_test.values]
    probs_cls = 1 / (1 + np.exp(-np.clip(X_b_test @ weights_cls, -20, 20)))
    preds_cls = (probs_cls >= 0.5).astype(int)

    acc = float(np.mean(y_test_cls == preds_cls))

    # Compute Precision, Recall, Macro F1
    tp = np.sum((preds_cls == 1) & (y_test_cls == 1))
    fp = np.sum((preds_cls == 1) & (y_test_cls == 0))
    fn = np.sum((preds_cls == 0) & (y_test_cls == 1))
    tn = np.sum((preds_cls == 0) & (y_test_cls == 0))

    precision = float(tp / (tp + fp)) if (tp + fp) > 0 else 0.0
    recall = float(tp / (tp + fn)) if (tp + fn) > 0 else 0.0
    f1 = float(2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    # Balanced Accuracy
    tpr = recall  # True Positive Rate
    tnr = float(tn / (tn + fp)) if (tn + fp) > 0 else 0.0  # True Negative Rate
    balanced_acc = float((tpr + tnr) / 2)

    # Macro F1 (per-class F1 averaged)
    # Class 0 F1
    tp0 = tn
    fp0 = fn
    fn0 = fp
    prec0 = float(tp0 / (tp0 + fp0)) if (tp0 + fp0) > 0 else 0.0
    rec0 = float(tp0 / (tp0 + fn0)) if (tp0 + fn0) > 0 else 0.0
    f1_0 = float(2 * prec0 * rec0 / (prec0 + rec0)) if (prec0 + rec0) > 0 else 0.0

    # Class 1 F1 (already computed as f1)
    macro_f1 = float((f1_0 + f1) / 2)

    # ROC-AUC (trapezoidal rule on ROC curve) - pure numpy implementation
    def compute_roc_auc(y_true: np.ndarray, y_scores: np.ndarray) -> float:
        """
        Compute ROC-AUC using unique-threshold trapezoidal rule.
        Sorts by scores DESCENDING (standard ROC convention).
        Handles ties by grouping all samples at each unique threshold.
        Guards single-class edge case and validates finite scores.
        """
        # Guard: single class in y_true
        if len(np.unique(y_true)) < 2:
            return 0.5

        # Validate finite scores (no NaN/Inf)
        if not np.all(np.isfinite(y_scores)):
            raise ValueError("y_scores contains NaN or Inf values")

        # Sort by scores DESCENDING (highest scores first = most likely positive)
        order = np.argsort(-y_scores)
        y_sorted = y_true[order]
        scores_sorted = y_scores[order]

        n_pos = np.sum(y_sorted)
        n_neg = len(y_sorted) - n_pos

        if n_pos == 0 or n_neg == 0:
            return 0.5

        # Cumulative TPR and FPR with tie handling
        # For tied scores, we group all samples at each unique threshold
        unique_scores = np.unique(scores_sorted)
        # np.unique returns ascending; reverse to descending for ROC traversal
        unique_scores = unique_scores[::-1]

        tp = 0
        fp = 0
        tpr_vals = [0.0]
        fpr_vals = [0.0]

        # Group by score threshold
        for threshold in unique_scores:
            # Count positive and negative at this exact threshold
            mask = (scores_sorted == threshold)
            tp += np.sum(y_sorted[mask])
            fp += np.sum(1 - y_sorted[mask])
            tpr_vals.append(tp / n_pos)
            fpr_vals.append(fp / n_neg)

        tpr_vals = np.array(tpr_vals)
        fpr_vals = np.array(fpr_vals)

        # Trapezoidal integration
        auc = np.sum((fpr_vals[1:] - fpr_vals[:-1]) * (tpr_vals[1:] + tpr_vals[:-1]) / 2)
        return float(auc)

    try:
        from sklearn.metrics import roc_auc_score
        # sklearn also guards single class
        if len(np.unique(y_test_cls)) < 2:
            roc_auc = 0.5
        else:
            roc_auc = float(roc_auc_score(y_test_cls, probs_cls))
    except ImportError:
        roc_auc = compute_roc_auc(y_test_cls, probs_cls)

    report = {
        "metadata": {
            "dataset_rows": int(len(df)),
            "train_fys": train_fys,
            "test_fys": test_fys,
            "feature_count": len(feature_names),
            "excluded_columns": EXCLUDED_COLUMNS,
        },
        "regression": {
            "target": "abr_acos_gap",
            "baseline_dummy": {"mae": baseline_mae, "rmse": baseline_rmse},
            "model_linear_regression": {"mae": mae, "rmse": rmse, "r2": r2},
            "feature_importance": sorted_imp,
        },
        "classification": {
            "target": "is_high_or_critical_stress",
            "baseline_dummy": {"accuracy": baseline_acc},
            "model_logistic_regression": {
                "accuracy": acc,
                "precision": precision,
                "recall": recall,
                "f1_score": f1,
                "macro_f1": macro_f1,
                "balanced_accuracy": balanced_acc,
                "roc_auc": roc_auc,
                "confusion_matrix": {"tp": int(tp), "fp": int(fp), "fn": int(fn), "tn": int(tn)}
            }
        }
    }

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    report_file = OUTPUT_DIR / "ml_metrics_report.json"
    with open(report_file, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    print(f"[ML] Metrics report saved to {report_file}")
    return report


if __name__ == "__main__":
    run_ml_pipeline()