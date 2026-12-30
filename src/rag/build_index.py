"""
DISCOM Tariff Analytics - Local Grounded RAG Pipeline Index Builder
Indexes Gold mart summaries and documentation into TF-IDF vectors.

100% local, deterministic, no API keys required.
"""

import json
from pathlib import Path
from typing import Optional

from src.utils.spark_session import get_spark_session, load_config, stop_spark_session

REPO_ROOT = Path(__file__).resolve().parents[2]
INDEX_DIR = REPO_ROOT / "outputs" / "rag_index"

# Simple pure-Python TF-IDF implementation (no sklearn dependency needed)
import math
from collections import Counter


def tokenize(text: str) -> list[str]:
    return [t for t in text.lower().replace("\n", " ").split() if t]


def build_tfidf(corpus: list[str]):
    """Build TF-IDF index for the given list of documents."""
    tokenized = [tokenize(doc) for doc in corpus]
    N = len(corpus)
    df_counts = Counter()
    for tokens in tokenized:
        for tok in set(tokens):
            df_counts[tok] += 1

    idf = {tok: math.log((N + 1) / (cnt + 1)) + 1 for tok, cnt in df_counts.items()}
    vectors = []
    for tokens in tokenized:
        tf = Counter(tokens)
        vec = {tok: (cnt / len(tokens)) * idf.get(tok, 0) for tok, cnt in tf.items()}
        vectors.append(vec)
    return vectors, idf


def cosine_similarity(v1: dict, v2: dict) -> float:
    common = set(v1.keys()) & set(v2.keys())
    dot = sum(v1[k] * v2[k] for k in common)
    norm1 = math.sqrt(sum(v ** 2 for v in v1.values()))
    norm2 = math.sqrt(sum(v ** 2 for v in v2.values()))
    if norm1 == 0 or norm2 == 0:
        return 0.0
    return dot / (norm1 * norm2)


def load_gold_marts_summaries(cfg: dict) -> list[dict]:
    """Generate compact factual summaries from Gold marts."""
    spark = get_spark_session("DISCOM-RAG-Index")
    env = cfg["environment"]
    if env == "local_wsl":
        base = Path(cfg["local_wsl"]["warehouse_dir"]).resolve() / f"{cfg['local_wsl']['database']}.db"
        read_fn = lambda name: spark.read.format("delta").load((base / f"gold_{name}").as_uri())
    else:
        db = f"{cfg[env]['catalog']}.{cfg[env]['schema']}"
        read_fn = lambda name: spark.table(f"{db}.gold_{name}")

    chunks = []

    try:
        # 1. Executive summary FY-level facts
        exec_df = read_fn("executive_summary_fy").toPandas()
        for _, row in exec_df.iterrows():
            fy = row["financial_year"]
            chunks.append({
                "source": "gold_executive_summary_fy",
                "id": f"exec_{fy}",
                "text": (
                    f"FY {fy} national summary: average ABR is {row['avg_abr']:.2f} Rs/kWh and average ACoS is "
                    f"{row['avg_acos']:.2f} Rs/kWh, giving an average ABR-ACoS gap of {row['avg_abr_acos_gap']:+.2f} Rs/kWh. "
                    f"Cost-reflective DISCOMs: {int(row['cost_reflective_discom_count'])} of {int(row['discom_count'])}. "
                    f"ToD adoption was {row['tod_adoption_pct']:.1f}% with average effective ToD score {row['avg_effective_tod_score']:.2f}. "
                    f"National RE capacity share was {row['national_re_capacity_share_pct']:.2f}%. "
                    f"Total revenue: {row['total_revenue_cr']:,.0f} Cr; total expenses: {row['total_expenses_cr']:,.0f} Cr."
                ),
            })

        # 2. Discom financial performance - top under-recovering and cost-reflective
        fin_df = read_fn("discom_financial_performance").toPandas()
        cost_reflective = fin_df[fin_df["is_cost_reflective"]]
        for _, row in cost_reflective.iterrows():
            chunks.append({
                "source": "gold_discom_financial_performance",
                "id": f"fin_cost_reflective_{row['discom_id']}",
                "text": (
                    f"{row['discom_name']} ({row['state_code']}, {row['discom_id']}) in {row['financial_year']} is "
                    f"cost-reflective: ABR {row['abr_per_unit']:.2f} >= ACoS {row['acos_per_unit']:.2f} "
                    f"(gap {row['abr_acos_gap']:+.2f} Rs/kWh). Stress band: {row['stress_band']}."
                ),
            })

        # Bottom 10 most under-recovering DISCOMs
        worst = fin_df.nsmallest(10, "abr_acos_gap")
        for _, row in worst.iterrows():
            chunks.append({
                "source": "gold_discom_financial_performance",
                "id": f"fin_worst_{row['discom_id']}_{row['financial_year']}",
                "text": (
                    f"{row['discom_name']} ({row['state_code']}, {row['discom_id']}) in {row['financial_year']} is "
                    f"severely under-recovering: ABR {row['abr_per_unit']:.2f} vs ACoS {row['acos_per_unit']:.2f} "
                    f"(gap {row['abr_acos_gap']:+.2f} Rs/kWh). AT&C loss: {row['atc_loss_pct']:.1f}%. "
                    f"Accumulated debt: {row['accumulated_debt_cr']:,.0f} Cr. Stress band: {row['stress_band']}."
                ),
            })

        # 3. State energy transition facts - ST32 Chandigarh
        state_df = read_fn("state_energy_transition").toPandas()
        st32 = state_df[state_df["state_id"] == "ST32"]
        for _, row in st32.iterrows():
            chunks.append({
                "source": "gold_state_energy_transition",
                "id": f"state_st32_{row['financial_year']}",
                "text": (
                    f"Chandigarh (ST32) in {row['financial_year']}: state is present in state-level facts with "
                    f"discom_count=0 (no DISCOMs operate there). Total generation {row['total_generation_mwh']:,.0f} MWh, "
                    f"RE generation share {row['re_generation_share_pct'] if row['re_generation_share_pct'] is not None else 'N/A'}%. "
                    f"Has nuclear synthetic flag: {row['has_nuclear_synthetic_flag']}."
                ),
            })

        # 4. Data caveats chunk
        chunks.append({
            "source": "data_dictionary_caveats",
            "id": "caveats_billing_scale",
            "text": (
                "Billing scale isolation caveat: bill_amount and amount_collected are NOT on the same currency scale "
                "as revenue_cr (which is in Crores). Never subtract, sum across, or mix them. Only use unit-agnostic "
                "collection_efficiency_pct for billing analytics."
            ),
        })
        chunks.append({
            "source": "data_dictionary_caveats",
            "id": "caveats_tod_masking",
            "text": (
                "ToD masking caveat: 312 rows have tod_available=false and carry synthetic non-zero tod_score values. "
                "Always use effective_tod_score (NULL for non-ToD rows) in analytics, ML, and RAG instead of raw tod_score."
            ),
        })
        chunks.append({
            "source": "data_dictionary_caveats",
            "id": "caveats_timestamps",
            "text": (
                "Timestamp fix caveat: raw billing_collection_events and peak_demand_events timestamps (2033-2040) are "
                "shifted -16 years to 2017-2024 in Silver. event_timestamp_raw is preserved for lineage."
            ),
        })
        chunks.append({
            "source": "data_dictionary_caveats",
            "id": "caveats_nuclear",
            "text": (
                "Nuclear generation synthetic flag caveat: nuclear capacity assignments are synthetic. Always preserve "
                "has_nuclear_synthetic_flag caveats in ML, RAG, and reports - never state nuclear generation as real."
            ),
        })
        chunks.append({
            "source": "data_dictionary_caveats",
            "id": "caveats_st32",
            "text": (
                "ST32 (Chandigarh) caveat: ST32 exists in dim_state and state facts but is absent in dim_discom. "
                "Always preserve via LEFT JOIN so discom_count = 0 for ST32 rows."
            ),
        })
        chunks.append({
            "source": "data_dictionary_caveats",
            "id": "caveats_substation",
            "text": (
                "Substation YoY drops caveat: 38 synthetic YoY drops are flagged with is_substation_yoy_drop. "
                "Never silently drop these rows."
            ),
        })

    finally:
        stop_spark_session(spark, cfg)

    return chunks


def load_docs_chunks() -> list[dict]:
    """Load documentation files as chunks."""
    doc_files = [
        ("README.md", "readme"),
        ("docs/architecture.md", "architecture"),
        ("docs/data_dictionary.md", "data_dictionary"),
    ]
    chunks = []
    for rel_path, source in doc_files:
        p = REPO_ROOT / rel_path
        if p.exists():
            text = p.read_text(encoding="utf-8")
            # Simple chunking: split on paragraph boundaries
            paragraphs = [p.strip() for p in text.split("\n\n") if len(p.strip()) > 80]
            for i, para in enumerate(paragraphs[:20]):
                chunks.append({"source": source, "id": f"{source}_para_{i}", "text": para})
    return chunks


def build_index(cfg: dict = None) -> Path:
    if cfg is None:
        cfg = load_config()

    gold_chunks = load_gold_marts_summaries(cfg)
    doc_chunks = load_docs_chunks()
    all_chunks = gold_chunks + doc_chunks

    corpus = [c["text"] for c in all_chunks]
    vectors, idf = build_tfidf(corpus)

    INDEX_DIR.mkdir(parents=True, exist_ok=True)
    index_data = {
        "chunks": all_chunks,
        "vectors": vectors,
    }
    out = INDEX_DIR / "rag_index.json"
    with open(out, "w", encoding="utf-8") as f:
        json.dump(index_data, f, indent=2)

    print(f"[RAG] Indexed {len(all_chunks)} chunks to {out}")
    return out


if __name__ == "__main__":
    build_index()
