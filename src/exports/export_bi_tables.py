"""
DISCOM Tariff Analytics - BI Serving Table Export
Exports clean CSV serving tables from all 6 Gold Delta marts to
outputs/bi_exports/ (gitignored) with manifest checksums and row counts.
"""

import csv
import hashlib
import json
from pathlib import Path

from src.utils.spark_session import get_spark_session, load_config, stop_spark_session

REPO_ROOT = Path(__file__).resolve().parents[2]
EXPORT_DIR = REPO_ROOT / "outputs" / "bi_exports"

GOLD_MARTS = [
    "gold_discom_financial_performance",
    "gold_consumer_cross_subsidy_matrix",
    "gold_tod_adoption_analysis",
    "gold_billing_collection_kpis",
    "gold_state_energy_transition",
    "gold_executive_summary_fy",
]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(8192), b""):
            h.update(block)
    return h.hexdigest()


def export_table(df_pandas, out_csv: Path) -> dict:
    df_pandas.to_csv(out_csv, index=False)
    return {
        "file": out_csv.name,
        "rows": int(len(df_pandas)),
        "columns": int(len(df_pandas.columns)),
        "sha256": sha256_file(out_csv),
        "bytes": out_csv.stat().st_size,
    }


def main():
    cfg = load_config()
    spark = get_spark_session("DISCOM-BI-Export")
    env = cfg["environment"]
    if env == "local_wsl":
        base = Path(cfg["local_wsl"]["warehouse_dir"]).resolve() / f"{cfg['local_wsl']['database']}.db"
        read_fn = lambda name: spark.read.format("delta").load((base / f"{name}").as_uri())
    else:
        db = f"{cfg[env]['catalog']}.{cfg[env]['schema']}"
        read_fn = lambda name: spark.table(f"{db}.{name}")

    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    manifest = {"tables": {}, "notes": {
        "billing_units": "bill_amount/amount_collected are not on revenue_cr scale; use collection_efficiency_pct only.",
        "tod_masking": "effective_tod_score is NULL for non-ToD rows; raw tod_score is synthetic for them.",
        "st32": "ST32 Chandigarh preserved with discom_count=0.",
        "nuclear": "Nuclear generation is synthetic; see has_nuclear_synthetic_flag.",
    }}

    try:
        for mart in GOLD_MARTS:
            pdf = read_fn(mart).toPandas()
            out_csv = EXPORT_DIR / f"{mart}.csv"
            stats = export_table(pdf, out_csv)
            manifest["tables"][mart] = stats
            print(f"[BI-EXPORT] {mart}: {stats['rows']} rows, {stats['columns']} cols, sha256={stats['sha256'][:12]}...")
    finally:
        stop_spark_session(spark, cfg)

    manifest_path = EXPORT_DIR / "manifest.json"
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
    print(f"[BI-EXPORT] Manifest written to {manifest_path}")


if __name__ == "__main__":
    main()
