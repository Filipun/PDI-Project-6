"""Backpressure experiment: how does the pipeline behave when the LLM is the
bottleneck (latency, rate limit) and how far does scaling the extractors help?

For every combination of extractor replicas and mock rate limit, repeated:
reset the stack, publish the same chunks, sample the consumer lag of every
stage each second until everything is processed.

    .venv/bin/python experiments/backpressure.py                       # defaults below
    .venv/bin/python experiments/backpressure.py --replicas 1,2,4,8 --rate-limits 0,2 --reports 10 --repeats 3

Output (experiments/results/backpressure/):
    runs.csv     one row per run: drain time (incl. chunker start-up), extraction time and
                 chunks/s from the lag series (1 s sampling), 429s, DLQ, max lag
    lag.csv      lag time series (run_id, t, lag per stage) for the plots
    meta.json    hardware and configuration
"""
from __future__ import annotations

import argparse
import collections
import time

from lib import Stack, log, out_dir, write_csv, write_meta

EXP = "backpressure"


def run_one(run_id: str, replicas: int, rate: float, args) -> dict:
    stack = Stack({
        "EXTRACTOR_REPLICAS": replicas,
        "MOCK_LATENCY_MS": args.latency_ms,
        "MOCK_LATENCY_JITTER_MS": args.latency_ms // 4,
        "MOCK_RATE_LIMIT_RPS": rate,
        "MOCK_ERROR_RATE": args.error_rate,
    })
    stack.reset()
    series = []

    def sample(t, lag, ends):
        series.append({"run_id": run_id, "replicas": replicas, "rate_limit_rps": rate, "t": round(t, 2),
                       "lag_extractors": lag["extractors"], "lag_validators": lag["validators"],
                       "lag_writers": lag["writers"], "chunks": ends["chunks"], "facts": ends["facts"]})

    t0 = time.time()
    publish_s = stack.ingest("--recorded", "--limit", str(args.reports))
    drain_s = stack.wait_drained(t0=t0, on_sample=sample)
    ends, counts, mock = stack.end_offsets(), stack.graph_counts(), stack.mock_stats()
    dlq = collections.Counter(f"{m.get('stage')}:{m.get('reason')}" for m in stack.dlq())
    stack.close()
    write_csv(out_dir(EXP) / "lag.csv", series)

    # extraction phase from the lag series, without chunker start-up and drain detection:
    # from the first sample with all chunks published to the first with no extractor lag
    total = ends["chunks"]
    t_pub = next((x["t"] for x in series if x["chunks"] == total), 0.0)
    t_ext = next((x["t"] for x in series if x["chunks"] == total and x["lag_extractors"] == 0), drain_s)
    extract_s = max(t_ext - t_pub, 1e-9)

    row = {
        "run_id": run_id, "replicas": replicas, "rate_limit_rps": rate, "latency_ms": args.latency_ms,
        "error_rate": args.error_rate, "reports": args.reports, "chunks": ends["chunks"],
        "publish_s": round(publish_s, 2), "drain_s": round(drain_s, 2),
        "chunks_per_s": round(ends["chunks"] / drain_s, 3),
        "extract_s": round(extract_s, 2), "extract_chunks_per_s": round(total / extract_s, 3),
        "facts_written": counts["assertions"], "facts_per_s": round(counts["assertions"] / drain_s, 3),
        "max_lag_extractors": max(s["lag_extractors"] for s in series),
        "llm_requests": mock["requests"], "llm_429": mock["http_429"], "llm_5xx": mock["http_5xx"],
        "dlq_extractor": sum(n for k, n in dlq.items() if k.startswith("extractor:")),
        "dlq_validator": sum(n for k, n in dlq.items() if k.startswith("validator:")),
        "dlq_reasons": ";".join(f"{k}={n}" for k, n in sorted(dlq.items())),
    }
    log(f"{run_id}: {row['chunks']} chunks in {row['drain_s']} s = {row['chunks_per_s']} chunks/s, "
        f"429s {row['llm_429']}, extractor DLQ {row['dlq_extractor']}")
    return row


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--replicas", default="1,2,4,8", help="extractor replicas (max = CHUNK_PARTITIONS)")
    ap.add_argument("--rate-limits", default="0,2", help="mock rate limits in requests/s, 0 = unlimited")
    ap.add_argument("--latency-ms", type=int, default=1000, help="mean mock LLM latency")
    ap.add_argument("--error-rate", type=float, default=0.0, help="mock HTTP 5xx rate")
    ap.add_argument("--reports", type=int, default=10, help="first N fully recorded reports")
    ap.add_argument("--repeats", type=int, default=3)
    args = ap.parse_args()

    replicas = [int(x) for x in args.replicas.split(",")]
    rates = [float(x) for x in args.rate_limits.split(",")]
    write_meta(EXP, args=vars(args))
    Stack().compose("--profile", "jobs", "build", capture=True)   # once, so that resets do not rebuild
    stamp = time.strftime("%Y%m%d-%H%M%S")
    for rep in range(1, args.repeats + 1):
        for rate in rates:
            for n in replicas:
                row = run_one(f"{stamp}-r{rep}-rps{rate:g}-x{n}", n, rate, args)
                write_csv(out_dir(EXP) / "runs.csv", [{**row, "repeat": rep}])
    log(f"done: {out_dir(EXP)}")


if __name__ == "__main__":
    main()
