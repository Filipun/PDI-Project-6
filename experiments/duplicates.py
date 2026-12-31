"""Duplicates experiment: which idempotency mechanism prevents which duplicate,
when workers crash and messages are redelivered (at-least-once) and the LLM is
non-deterministic?

Matrix: mechanism configuration x failure scenario, each repeated. Every run
uses the mock with output variation (MOCK_VARIATION_RATE), so that a repeated
LLM call can return a different answer, as a real LLM does.

Mechanisms (all on = the default system):
    USE_OUTPUT_STORE    extractor reuses the stored LLM output on redelivery (Redis SET NX)
    IDEMPOTENT_WRITES   writer uses MERGE on deterministic keys instead of CREATE
    NEO4J_CONSTRAINTS   uniqueness constraints in Neo4j (matter with concurrent writers)

Failure scenarios: a worker exits abruptly after its output is sent but
before the offset is committed, so the message is processed again.

    .venv/bin/python experiments/duplicates.py
    .venv/bin/python experiments/duplicates.py --configs all_on,no_store --faults none,extractor --repeats 3

Output (experiments/results/duplicates/runs.csv), per run:
    duplicate_*            queries/duplicates.cypher (extra nodes / edges; 0 = no duplicate)
    redelivered_chunks     chunks extracted more than once (candidate-facts topic)
    divergent_chunks       ... of which the repeated extraction gave a different answer
    facts / assertions     graph size (compare with the no-fault run of the same config)
    dlq_writer             facts rejected by a Neo4j constraint (CREATE of an existing key)
    restarts_*             injected crashes per service
"""
from __future__ import annotations

import argparse
import collections
import time

from lib import Stack, log, out_dir, write_csv, write_meta

EXP = "duplicates"

CONFIGS = {
    "all_on": {},
    "no_store": {"USE_OUTPUT_STORE": "false"},
    "no_merge": {"IDEMPOTENT_WRITES": "false"},
    "no_constraints_2writers": {"NEO4J_CONSTRAINTS": "false", "WRITER_REPLICAS": 2},
    "all_off": {"USE_OUTPUT_STORE": "false", "IDEMPOTENT_WRITES": "false", "NEO4J_CONSTRAINTS": "false"},
}

FAULTS = {
    "none": {},
    "extractor": {"EXTRACTOR_FAIL_POINT": "after_produce"},
    "validator": {"VALIDATOR_FAIL_POINT": "after_produce"},
    "writer": {"WRITER_FAIL_POINT": "after_write"},
}


def run_one(run_id: str, config: str, fault: str, args) -> dict:
    env = {
        "EXTRACTOR_REPLICAS": args.extractors,
        "MOCK_LATENCY_MS": args.latency_ms,
        "MOCK_LATENCY_JITTER_MS": args.latency_ms // 4,
        "MOCK_VARIATION_RATE": args.variation,
        **CONFIGS[config],
        **FAULTS[fault],
    }
    prob_key = {"extractor": "EXTRACTOR_FAIL_PROB", "validator": "VALIDATOR_FAIL_PROB", "writer": "WRITER_FAIL_PROB"}
    if fault in prob_key:
        env[prob_key[fault]] = args.fail_prob
    stack = Stack(env)
    stack.reset()
    t0 = time.time()
    stack.ingest("--recorded", "--limit", str(args.reports))
    drain_s = stack.wait_drained(t0=t0)

    # repeated extractions of a chunk, and whether the answer differed
    outputs = collections.defaultdict(list)
    for m in stack.read_topic("candidate-facts"):
        outputs[m["extraction_key"]].append(m["raw_output"])
    redelivered = sum(1 for o in outputs.values() if len(o) > 1)
    divergent = sum(1 for o in outputs.values() if len(set(o)) > 1)
    dlq = collections.Counter(m.get("stage", "validator") for m in stack.dlq())

    row = {
        "run_id": run_id, "config": config, "fault": fault,
        "fail_prob": args.fail_prob if fault != "none" else 0, "variation": args.variation,
        "reports": args.reports, "drain_s": round(drain_s, 1),
        **{f"dup_{k.removeprefix('duplicate_')}": v for k, v in stack.duplicate_checks().items()
           if k.startswith("duplicate_")},
        "redelivered_chunks": redelivered, "divergent_chunks": divergent,
        # writer DLQ = facts lost to constraint violations (CREATE without MERGE)
        "dlq_validator": dlq["validator"], "dlq_writer": dlq["writer"], "dlq_extractor": dlq["extractor"],
        **stack.graph_counts(),
        **{f"restarts_{s}": stack.restarts(s) for s in ("extractor", "validator", "writer")},
        **{f"{k}": v for k, v in stack.consistency_checks().items()},
    }
    stack.close()
    dups = {k: v for k, v in row.items() if k.startswith("dup_") and v}
    log(f"{run_id}: duplicates {dups or 'none'}, redelivered {redelivered}, divergent {divergent}, "
        f"facts {row['facts']}, crashes {row['restarts_extractor'] + row['restarts_validator'] + row['restarts_writer']}")
    return row


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--configs", default=",".join(CONFIGS), help=f"subset of {list(CONFIGS)}")
    ap.add_argument("--faults", default=",".join(FAULTS), help=f"subset of {list(FAULTS)}")
    ap.add_argument("--fail-prob", type=float, default=0.05, help="crash probability per message")
    ap.add_argument("--variation", type=float, default=1.0, help="share of LLM calls with a perturbed answer (1.0: a repeated call always differs unless the output is empty)")
    ap.add_argument("--extractors", type=int, default=4)
    ap.add_argument("--latency-ms", type=int, default=300)
    ap.add_argument("--reports", type=int, default=5, help="first N fully recorded reports")
    ap.add_argument("--repeats", type=int, default=3)
    args = ap.parse_args()

    write_meta(EXP, args=vars(args), configs=CONFIGS, faults=FAULTS)
    Stack().compose("--profile", "jobs", "build", capture=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    for rep in range(1, args.repeats + 1):
        for config in args.configs.split(","):
            for fault in args.faults.split(","):
                row = run_one(f"{stamp}-r{rep}-{config}-{fault}", config, fault, args)
                write_csv(out_dir(EXP) / "runs.csv", [{**row, "repeat": rep}])
    log(f"done: {out_dir(EXP)}")


if __name__ == "__main__":
    main()
