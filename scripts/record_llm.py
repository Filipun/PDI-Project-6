#!/usr/bin/env python3
"""Extract the corpus once with the real LLM and record the responses for the
mock LLM (required task 4). Resumable: chunks already recorded are skipped.

The real LLM is configured by REAL_LLM_* in .env (see .env.example), e.g. Gemini.
Check the setup first with `make llm-check`.

    make record ARGS="--limit 2"     # try on a few reports first
    make record                      # whole corpus; re-run after a quota stop to continue

Output: recordings/<model>/<prompt_version>.jsonl, one line per chunk:
    {request_hash, report_id, chunk_id, model, prompt_version, content, latency_ms, recorded_at}
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services"))

from common import config  # noqa: E402
from common.chunking import chunk_text  # noqa: E402
from common.llm_client import LLMClient, LLMConfigError, LLMFailed  # noqa: E402
from common.messages import utcnow  # noqa: E402
from common.prompt import PROMPT_VERSION, build_messages, request_hash  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--corpus", default=str(ROOT / "data/corpus/reports.jsonl"))
    ap.add_argument("--limit", type=int, help="first N reports only")
    ap.add_argument("--report", action="append", help="only these report ids")
    ap.add_argument("--max-consecutive-failures", type=int, default=3,
                    help="stop after this many failed chunks in a row (quota exhausted, outage); default 3")
    args = ap.parse_args()

    llm = LLMClient.from_env(config.REAL_LLM_PREFIX)
    out = ROOT / "recordings" / re.sub(r"[^\w.-]+", "_", llm.model) / f"{PROMPT_VERSION}.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    done = set()
    if out.exists():
        done = {json.loads(l)["request_hash"] for l in out.open(encoding="utf-8")}
    print(f"model={llm.model} url={llm.base_url} json_mode={llm.json_mode} "
          f"rpm={60 / llm.min_interval if llm.min_interval else 'unlimited'} prompt={PROMPT_VERSION}; "
          f"{len(done)} already recorded -> {out.relative_to(ROOT)}")

    n_reports = n_new = 0
    failed: list[str] = []
    consecutive_failures = 0
    stopped = False
    with open(args.corpus, encoding="utf-8") as f, out.open("a", encoding="utf-8") as sink:
        for line in f:
            report = json.loads(line)
            if args.report and report["report_id"] not in args.report:
                continue
            chunks = chunk_text(report["text"], config.CHUNK_MAX_CHARS)
            for i, text in enumerate(chunks):
                messages = build_messages(text)
                h = request_hash(messages)
                if h in done:
                    continue
                try:
                    content, latency = llm.complete(messages)
                except LLMFailed as e:
                    # not recorded, so a re-run retries it; the mock answers such a chunk with a miss
                    failed.append(f"{report['report_id']}:{i}")
                    print(f"  {report['report_id']} chunk {i + 1}/{len(chunks)}: FAILED {e}", file=sys.stderr)
                    consecutive_failures += 1
                    if consecutive_failures >= args.max_consecutive_failures:
                        print(f"stopping: {consecutive_failures} failures in a row, probably the quota is "
                              "exhausted (daily limits reset at midnight Pacific time); re-run later to continue",
                              file=sys.stderr)
                        stopped = True
                        break
                    continue
                consecutive_failures = 0
                sink.write(json.dumps({
                    "request_hash": h, "report_id": report["report_id"], "chunk_id": i,
                    "model": llm.model, "prompt_version": PROMPT_VERSION,
                    "content": content, "latency_ms": round(latency, 1), "recorded_at": utcnow(),
                }, ensure_ascii=False) + "\n")
                sink.flush()
                done.add(h)
                n_new += 1
                print(f"  {report['report_id']} chunk {i + 1}/{len(chunks)}: {latency:.0f} ms")
            if stopped:
                break
            n_reports += 1
            if args.limit and n_reports >= args.limit:
                break
    print(f"recorded {n_new} new responses, {len(failed)} failed (re-run to retry); LLM stats {llm.stats}")
    if failed:
        print("failed chunks: " + ", ".join(failed), file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except LLMConfigError as e:
        sys.exit(f"LLM configuration error: {e}\nCheck REAL_LLM_* in .env, e.g. with `make llm-check`.")
