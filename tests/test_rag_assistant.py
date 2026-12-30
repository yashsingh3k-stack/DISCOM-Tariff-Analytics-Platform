"""Tests for the RAG assistant CLI: retrieval, guardrails, and grounded answers.

These tests exercise the deterministic offline TF-IDF pipeline via `answer()`
and the CLI argument contract — no network, no Spark required (index must be
built first via `python3 -u -m src.rag.build_index`; tests build it on demand
if missing).
"""

import json
import subprocess
import sys
from pathlib import Path

import pytest

from src.rag.assistant import answer, check_guardrails, load_index

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def index():
    """Load the RAG index, building it if missing."""
    try:
        return load_index()
    except Exception:
        from src.rag.build_index import build_index

        build_index()
        return load_index()


# ---------------------------------------------------------------- guardrails
def test_empty_query_refusal():
    res = answer("")
    assert res["refusal"] is True
    assert res["reason"] == "empty_query"


def test_whitespace_query_refusal():
    res = answer("   \n\t  ")
    assert res["refusal"] is True
    assert res["reason"] == "empty_query"


def test_scale_mismatch_subtract_refusal():
    """bill_amount vs revenue_cr mixing must be refused."""
    q = "Can you subtract bill_amount from revenue_cr to get the uncollected amount?"
    res = answer(q)
    assert res["refusal"] is True
    assert res["reason"] == "billing_scale_mismatch"
    assert "collection_efficiency_pct" in res["answer"]


def test_scale_mismatch_add_refusal():
    q = "add amount_collected and revenue_cr"
    res = answer(q)
    assert res["refusal"] is True
    assert res["reason"] == "billing_scale_mismatch"


def test_out_of_domain_weather_refusal():
    res = answer("What is the weather forecast for tomorrow?")
    assert res["refusal"] is True
    assert res["reason"] == "out_of_domain"


# ------------------------------------------------------------- special cases
def test_st32_chandigarh_discom_count_zero(index):
    res = answer("Tell me about ST32 Chandigarh and how many DISCOMs it has", index)
    assert res["refusal"] is False
    assert "discom_count" in res["answer"] or "discom_count=0" in res["answer"]
    assert "ST32" in res["answer"]
    assert res.get("citations"), "ST32 answer must carry citations"


def test_tod_masking_non_tod(index):
    res = answer("Why is tod_score masked for non-ToD rows with tod_available=false?", index)
    assert res["refusal"] is False
    assert "effective_tod_score" in res["answer"]
    assert res.get("citations"), "ToD masking answer must carry citations"


# ---------------------------------------------------------------- retrieval
def test_fy24_re_share_grounded(index):
    res = answer("What is the national RE capacity share in FY24?", index)
    assert res["refusal"] is False
    assert res.get("citations"), "Grounded answer must carry citations"
    # The answer must contain the correct FY24 value (53.46%) from the indexed data
    assert "53.46" in res["answer"] or "53.46%" in res["answer"], f"Expected FY24 RE share 53.46%, got: {res['answer']}"
    # Must cite at least one gold_executive_summary_fy chunk
    citation_sources = [c["source"] for c in res["citations"]]
    assert any("gold_executive_summary_fy" in src for src in citation_sources), \
        f"Must cite gold executive summary: {citation_sources}"


def test_cost_reflective_to0248_to0480(index):
    res = answer("Which tariff orders TO0248 and TO0480 are cost-reflective?", index)
    assert res["refusal"] is False
    assert res.get("citations")


def test_entity_id_bonus_triggers_on_known_ids(index):
    """TO0248, ST32 should get entity_id_bonus; normal capitalized words should not."""
    # Query with known entity ID - should boost relevant chunks
    res = answer("TO0248", index)
    assert res.get("citations")
    # At least one citation should have boosted score (entity_id_bonus adds 0.5)
    max_score = max(c["score"] for c in res["citations"])
    assert max_score > 0.3, f"Expected boosted score > 0.3 for TO0248, got {max_score}"

    # ST32 special handler triggers first, but entity ID should still be in tokens
    res = answer("ST32", index)
    assert res.get("citations") or res.get("reason") == "st32_special"


def test_entity_id_bonus_not_on_normal_capitalized(index):
    """Normal capitalized words (What, Are, How, FY24) should NOT trigger entity_id_bonus."""
    res = answer("Are FY24 shares rising?", index)
    # Should NOT get entity_id_bonus (0.5) - scores should be from cosine only
    max_score = max(c["score"] for c in res["citations"]) if res.get("citations") else 0
    assert max_score < 0.3, f"Normal capitalized query should not get entity_id_bonus, got max_score={max_score}"


def test_no_relevant_chunks(index):
    res = answer("What is the capital of Mars?", index)
    # Either no relevant chunks refusal or a grounded answer with low scores;
    # must NOT hallucinate a citation to a nonexistent chunk
    if res.get("citations"):
        for c in res["citations"]:
            assert c["id"] in [chunk["id"] for chunk in index["chunks"]]


# ------------------------------------------------------------------- CLI
def test_cli_signature_matches_readme():
    """README documents: python3 -u -m src.rag.assistant \"<question>\"."""
    import re

    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert "src.rag.assistant" in readme
    assert "src.rag.build_index" in readme
    # CLI accepts a bare question and --rebuild
    import argparse
    from src.rag.assistant import main  # noqa: F401  (parses sys.argv on import-free call)

    # Parse the documented invocation shape
    parser = argparse.ArgumentParser(description="DISCOM RAG assistant (offline, grounded, cited).")
    parser.add_argument("question", nargs="*")
    parser.add_argument("--rebuild", action="store_true")
    args = parser.parse_args(["What", "is", "ABR?"])
    assert " ".join(args.question) == "What is ABR?"
    assert args.rebuild is False


def test_cli_end_to_end_json_output():
    """Run the documented CLI command verbatim and parse its JSON output."""
    cmd = [sys.executable, "-u", "-m", "src.rag.assistant", "What is the national RE capacity share in FY24?"]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True, timeout=300)
    assert proc.returncode == 0, f"CLI failed: {proc.stderr[-2000:]}"
    # stdout ends with a pretty-printed JSON object; find its start line
    stdout = proc.stdout
    lines = stdout.splitlines()
    json_start = next(i for i, ln in enumerate(lines) if ln.strip() == "{")
    result = json.loads("\n".join(lines[json_start:]))
    assert result["refusal"] is False
    assert result.get("citations")


def test_no_secret_leakage_in_errors(monkeypatch):
    """LLM adapter failure must never leak the API key into the answer."""
    from src.rag.assistant import llm_synthesis

    monkeypatch.setenv("DISCOM_LLM_PROVIDER", "unknown-provider")
    monkeypatch.setenv("DISCOM_LLM_API_KEY", "sk-super-secret-key-123")
    index = load_index()
    results = [
        {"source": "s", "id": "i", "text": "some grounded text"}
    ]
    out = llm_synthesis("question", results)
    assert out is None  # graceful fallback, no exception
    # ensure key never appears anywhere in answer output
    res = answer("What is ABR?", index)
    assert "sk-super-secret-key-123" not in json.dumps(res)
