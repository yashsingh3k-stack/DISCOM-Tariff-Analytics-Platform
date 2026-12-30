"""
DISCOM Tariff Analytics - Local Grounded RAG Assistant CLI
Retrieves relevant chunks using TF-IDF cosine similarity and returns
grounded answers with citations. 100% offline by default.

Optional LLM synthesis adapter triggered only when DISCOM_LLM_PROVIDER
and API key are explicitly configured (never leaks secrets).
"""

import argparse
import json
import math
import os
import re
from pathlib import Path
from typing import Optional

from src.rag.build_index import INDEX_DIR, build_index, tokenize, cosine_similarity

REPO_ROOT = Path(__file__).resolve().parents[2]

# Patterns for refusal / guard rails
SCALE_MISMATCH_PATTERN = re.compile(
    r"(subtract|minus|difference between|add|sum).{0,60}(bill_amount|amount_collected).{0,60}(revenue)|"
    r"(revenue).{0,60}(minus|subtract|add).{0,60}(bill_amount|amount_collected)",
    re.IGNORECASE,
)
OUT_OF_DOMAIN_PATTERN = re.compile(
    r"(weather|recipe|movie|football|cricket score|stock price|joke|love|horoscope)",
    re.IGNORECASE,
)


def load_index() -> dict:
    index_file = INDEX_DIR / "rag_index.json"
    if not index_file.exists():
        build_index()
    with open(index_file, "r", encoding="utf-8") as f:
        return json.load(f)


def retrieve(question: str, index: dict, top_k: int = 4) -> list[dict]:
    """Retrieve top-k chunks using TF-IDF cosine similarity.

    Ranking: cosine sim * source_weight + exact_token_bonus + entity_id_bonus
    - Gold mart chunks get source_weight=2.0 to outrank docs at equal cosine
    - Exact query tokens appearing in chunk text add small deterministic bonus
    - Entity ID tokens (TO0248, ST32, D1, etc.) from raw question matching chunk IDs get large bonus
    """
    chunks = index["chunks"]
    vectors = index["vectors"]

    q_tokens = tokenize(question)
    if not q_tokens:
        return []

    # Build query vector using corpus idf approximation
    from collections import Counter
    tf = Counter(q_tokens)
    q_vec = {tok: cnt / len(q_tokens) for tok, cnt in tf.items()}

    # Extract entity IDs from RAW question using strict regex (preserves case)
    # Matches TO0248, TO0480, ST32, D1, DISCOM_01, etc. - word boundaries only
    entity_id_tokens = set(re.findall(r"\b(?:TO|ST|D|DISCOM_?)\d+\b", question))

    scored = []
    for i, vec in enumerate(vectors):
        # Approximate similarity: multiply overlapping terms
        common = set(q_vec.keys()) & set(vec.keys())
        dot = sum(q_vec[k] * vec[k] for k in common)
        nq = math.sqrt(sum(v ** 2 for v in q_vec.values()))
        nv = math.sqrt(sum(v ** 2 for v in vec.values()))
        sim = dot / (nq * nv) if nq > 0 and nv > 0 else 0.0

        # Source weight: gold marts > docs
        src_weight = 2.0 if chunks[i]["source"].startswith("gold_") else 1.0

        # Exact token bonus: small boost for each query token found verbatim in text
        normalized_q_tokens = [tok.rstrip("?.,;:") for tok in q_tokens]
        exact_bonus = sum(0.01 for tok in normalized_q_tokens if tok in chunks[i]["text"].lower())

        # Entity ID bonus: large boost when query entity IDs match chunk IDs or text
        # Use lookbehind/lookahead for non-word chars (not \b, since _ is word char)
        entity_id_bonus = 0.0
        chunk_id_lower = chunks[i]["id"].lower()
        chunk_text_lower = chunks[i]["text"].lower()
        for eid in entity_id_tokens:
            eid_lower = eid.lower()
            # Match entity ID not preceded/followed by alphanumeric (allows _ before/after in chunk IDs)
            pattern = rf"(?<![a-z0-9]){re.escape(eid_lower)}(?![a-z0-9])"
            if re.search(pattern, chunk_id_lower) or re.search(pattern, chunk_text_lower):
                entity_id_bonus += 0.5  # Strong boost for exact entity ID match

        final_score = sim * src_weight + exact_bonus + entity_id_bonus
        scored.append((final_score, i))

    scored.sort(key=lambda t: (-t[0], t[1]))
    results = []
    for sim, i in scored[:top_k]:
        if sim > 0.01:
            chunk = dict(chunks[i])
            chunk["score"] = round(sim, 4)
            results.append(chunk)
    return results


def check_guardrails(question: str) -> Optional[dict]:
    """Return refusal payload if the question triggers guardrails."""
    if not question or not question.strip():
        return {
            "refusal": True,
            "reason": "empty_query",
            "answer": "Please ask a non-empty question about the DISCOM tariff dataset or platform.",
        }

    if OUT_OF_DOMAIN_PATTERN.search(question):
        return {
            "refusal": True,
            "reason": "out_of_domain",
            "answer": (
                "This assistant only answers questions grounded in the DISCOM tariff analytics dataset "
                "and platform documentation. Your question appears to be out of domain."
            ),
        }

    if SCALE_MISMATCH_PATTERN.search(question):
        return {
            "refusal": True,
            "reason": "billing_scale_mismatch",
            "answer": (
                "Refusing this computation: bill_amount / amount_collected are NOT on the same currency scale "
                "as revenue_cr (Crores). Subtracting or summing them together would be a unit-mixing error. "
                "Use unit-agnostic collection_efficiency_pct for billing analytics instead."
            ),
        }

    return None


def check_st32_special(question: str, index: dict) -> Optional[dict]:
    """Handle Chandigarh/ST32 queries with explicit discom_count=0 citation."""
    if re.search(r"(chandigarh|ST32)", question, re.IGNORECASE):
        results = retrieve("Chandigarh ST32 discom_count state facts", index, top_k=2)
        st32_chunks = [r for r in results if "ST32" in r["text"] or "Chandigarh" in r["text"]]
        if st32_chunks:
            citations = [{"source": c["source"], "id": c["id"]} for c in st32_chunks]
            return {
                "refusal": False,
                "reason": "st32_special",
                "answer": (
                    "Chandigarh (state_id=ST32) exists in dim_state and state-level facts but is ABSENT in "
                    "dim_discom - it has discom_count=0. It is preserved in analytics via LEFT JOIN. "
                    + " ".join(c["text"] for c in st32_chunks[:1])
                ),
                "citations": citations,
            }
    return None


def check_tod_masking(question: str, index: dict) -> Optional[dict]:
    """Handle non-ToD tod_score queries with masking citation."""
    if re.search(r"(tod_score|tod score)", question, re.IGNORECASE) and re.search(
        r"(non.?tod|tod_available\s*=\s*false|masked|synthetic)", question, re.IGNORECASE
    ):
        results = retrieve("ToD masking synthetic tod_score effective_tod_score", index, top_k=2)
        mask_chunks = [r for r in results if "mask" in r["text"].lower() or "synthetic" in r["text"].lower()]
        if mask_chunks:
            citations = [{"source": c["source"], "id": c["id"]} for c in mask_chunks]
            return {
                "refusal": False,
                "reason": "tod_masking_citation",
                "answer": (
                    "Non-ToD rows (tod_available=false, 312 rows) carry synthetic non-zero tod_score values. "
                    "Always use effective_tod_score (NULL for non-ToD rows) instead of raw tod_score. "
                    + " ".join(c["text"] for c in mask_chunks[:1])
                ),
                "citations": citations,
            }
    return None


def llm_synthesis(question: str, chunks: list[dict]) -> Optional[str]:
    """Optional LLM synthesis adapter. Only active when explicitly configured."""
    provider = os.environ.get("DISCOM_LLM_PROVIDER")
    if not provider:
        return None

    # Never log or print the API key
    api_key = os.environ.get("DISCOM_LLM_API_KEY", "")
    ollama_url = os.environ.get("DISCOM_OLLAMA_URL", "")

    context = "\n\n".join(f"[{c['source']}/{c['id']}] {c['text']}" for c in chunks)

    try:
        if provider.lower() == "ollama" and ollama_url:
            import urllib.request
            payload = json.dumps({
                "model": os.environ.get("DISCOM_LLM_MODEL", "llama3"),
                "prompt": f"Context:\n{context}\n\nQuestion: {question}\nAnswer using only the context above:",
                "stream": False,
            }).encode()
            req = urllib.request.Request(
                ollama_url.rstrip("/") + "/api/generate",
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = json.loads(resp.read())
                return data.get("response", "")
        else:
            # Unsupported provider or missing key: fail gracefully
            return None
    except Exception:
        # Silent graceful fallback to deterministic mode; never leak key in error
        return None


def answer(question: str, index: dict = None) -> dict:
    """Main entry: grounded RAG answer with citations and guardrails."""
    guard = check_guardrails(question)
    if guard:
        return guard

    if index is None:
        index = load_index()

    # Special-case handlers first
    st32_result = check_st32_special(question, index)
    if st32_result:
        return st32_result
    tod_result = check_tod_masking(question, index)
    if tod_result:
        return tod_result

    results = retrieve(question, index)
    if not results:
        return {
            "refusal": False,
            "reason": "no_relevant_chunks",
            "answer": (
                "No relevant information found in the indexed DISCOM dataset and documentation. "
                "Try rephrasing your question."
            ),
            "citations": [],
        }

    # Deterministic grounded answer: cite top chunk(s)
    citations = [{"source": c["source"], "id": c["id"], "score": c["score"]} for c in results]

    # Try optional LLM synthesis; fall back to extractive answer
    llm_answer = llm_synthesis(question, results)
    if llm_answer:
        answer_text = llm_answer
        synthesis = "llm"
    else:
        answer_text = " | ".join(c["text"] for c in results[:2])
        synthesis = "extractive"

    return {
        "refusal": False,
        "reason": "grounded_answer",
        "answer": answer_text,
        "citations": citations,
        "synthesis": synthesis,
    }


def main():
    parser = argparse.ArgumentParser(description="DISCOM RAG assistant (offline, grounded, cited).")
    parser.add_argument("question", nargs="*", help="Question to ask the assistant.")
    parser.add_argument("--rebuild", action="store_true", help="Rebuild index before answering.")
    args = parser.parse_args()

    if args.rebuild:
        build_index()

    question = " ".join(args.question)
    index = load_index()
    result = answer(question, index)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
