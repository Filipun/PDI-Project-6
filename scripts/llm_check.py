#!/usr/bin/env python3
"""Check the real-LLM setup (REAL_LLM_* in .env) with a single request.

    make llm-check                          # one chunk -> LLM -> validator
    make llm-check ARGS="--models"          # list the models the key can use
    make llm-check ARGS="--report aa23-025a --chunk 0"
    make llm-check ARGS="--prefix LLM_"     # check the pipeline's LLM_* settings instead

What it does:
1. prints the settings (the key is masked),
2. sends one chunk with the project prompt; if the provider rejects
   response_format=json_object, it retries without it and says which setting to use,
3. runs the answer through the validator and prints accepted facts and rejections.
Costs one request (two if JSON mode has to be probed).
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services"))

from common import config  # noqa: E402
from common.chunking import chunk_text  # noqa: E402
from common.llm_client import LLMClient, LLMConfigError, LLMFailed  # noqa: E402
from common.messages import CandidateMsg, ChunkMsg, extraction_key  # noqa: E402
from common.normalise import AliasResolver  # noqa: E402
from common.prompt import PROMPT_VERSION, build_messages  # noqa: E402
from validator.logic import Rules, Validator  # noqa: E402

DEFAULT_REPORT, DEFAULT_CHUNK = "aa20-301a", 3   # Kimsuky, BabyShark, PowerShell: a few clear facts


def mask(key: str) -> str:
    if not key or key == "none":
        return "(not set)"
    return key[:4] + "…" + key[-4:] if len(key) > 12 else "****"


def load_chunk(report_id: str, chunk_id: int) -> ChunkMsg:
    corpus = ROOT / "data/corpus/reports.jsonl"
    if not corpus.exists():
        sys.exit("data/corpus/reports.jsonl is missing: run `make data` first")
    for line in corpus.open(encoding="utf-8"):
        r = json.loads(line)
        if r["report_id"] == report_id:
            chunks = chunk_text(r["text"], config.CHUNK_MAX_CHARS)
            if not 0 <= chunk_id < len(chunks):
                sys.exit(f"{report_id} has chunks 0..{len(chunks) - 1}")
            return ChunkMsg(report_id=report_id, report_hash=r["text_sha256"], source_url=r["source_url"],
                            chunk_id=chunk_id, n_chunks=len(chunks), text=chunks[chunk_id])
    sys.exit(f"report {report_id} not in the corpus")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--prefix", default=config.REAL_LLM_PREFIX, help="settings prefix (default REAL_LLM_)")
    ap.add_argument("--models", action="store_true", help="only list available models")
    ap.add_argument("--report", default=DEFAULT_REPORT)
    ap.add_argument("--chunk", type=int, default=DEFAULT_CHUNK)
    args = ap.parse_args()
    p = args.prefix

    base_url, model = config.env(p + "BASE_URL"), config.env(p + "MODEL")
    print(f"{p}BASE_URL = {base_url or '(not set)'}")
    print(f"{p}MODEL    = {model or '(not set)'}")
    print(f"{p}API_KEY  = {mask(config.env(p + 'API_KEY', ''))}")
    print(f"{p}JSON_MODE= {config.env(p + 'JSON_MODE', 'json_object')}   {p}RPM = {config.env(p + 'RPM', '0')}")
    if not base_url:
        print(f"\nset {p}BASE_URL, {p}MODEL and {p}API_KEY in .env (see .env.example)")
        return 1

    if args.models or not model:
        llm = LLMClient(base_url=base_url, model=model or "-", api_key=config.env(p + "API_KEY", "none"))
        models = llm.list_models()
        print(f"\n{len(models)} models available:")
        for m in models:
            print("  " + m)
        if not model:
            print(f"\nset {p}MODEL to one of them")
        return 0 if model else 1

    llm = LLMClient.from_env(p)
    chunk = load_chunk(args.report, args.chunk)
    print(f"\nchunk {chunk.chunk_key} ({len(chunk.text)} chars), prompt {PROMPT_VERSION}")

    try:
        content, latency = llm.complete(build_messages(chunk.text))
    except LLMFailed as e:
        mentions_json = any(w in e.detail.lower() for w in ("response_format", "json_object", "response_mime_type"))
        if e.reason == "llm_rejected_request" and llm.json_mode == "json_object" and mentions_json:
            print(f"request rejected with response_format=json_object ({e.detail[:200]})\n"
                  "retrying without it ...")
            llm.json_mode = "none"
            content, latency = llm.complete(build_messages(chunk.text))
            print(f">>> works without JSON mode: set {p}JSON_MODE=none in .env")
        else:
            raise
    print(f"answer in {latency:.0f} ms:\n")
    print(content[:3000] + ("\n…" if len(content) > 3000 else ""))

    validator = Validator(Rules.load(ROOT / "config/validator-rules.yaml"),
                          AliasResolver(ROOT / "data/aliases/alias_index.json"))
    cand = CandidateMsg(chunk=chunk, model=llm.model, prompt_version=PROMPT_VERSION, from_store=False,
                        extraction_key=extraction_key(chunk.report_hash, chunk.chunk_id, llm.model, PROMPT_VERSION),
                        raw_output=content)
    res = validator.validate(cand)
    print(f"\nvalidator: {len(res.facts)} accepted, {len(res.rejected)} rejected")
    for f in res.facts:
        print(f"  OK  {f.subject.name} ({f.subject.type}) -{f.relation}-> {f.object.name} ({f.object.type})"
              f"  conf={f.provenance.confidence}")
    for r in res.rejected:
        print(f"  DLQ {r.reason}: {r.detail[:150]}")
    print(f"\nLLM stats: {llm.stats}")
    if any(r.reason == "parse_error" for r in res.rejected):
        print(f">>> the answer is not valid JSON; try {p}JSON_MODE=json_object or another model")
        return 1
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except LLMConfigError as e:
        sys.exit(f"\nLLM configuration error: {e}")
    except LLMFailed as e:
        sys.exit(f"\nLLM call failed: {e}")
