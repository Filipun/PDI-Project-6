"""Reprocessing experiment: the validator rules change (v1 -> v2); rebuild the
graph from the retained Kafka log without calling the LLM again.

The candidate-facts topic keeps every raw LLM output (retention -1), so a
rules change only needs the validator to re-read it from offset 0. Two
strategies for the graph:

    rebuild    wipe the graph, replay; the graph is empty/incomplete until done
    in-place   replay into the live graph (assertions carry validator_version),
               then delete what only older rule versions asserted; the graph
               stays queryable, mixed versions are visible until the cleanup

Each strategy is checked against a fresh ingestion with v2 (same fact set?)
and with queries/consistency.cypher.

    .venv/bin/python experiments/reprocessing.py run [--reports 10] [--repeats 3]
    .venv/bin/python experiments/reprocessing.py replay --strategy in-place --rules validator-rules.yaml

Output: experiments/results/reprocessing/runs.csv
"""
from __future__ import annotations

import argparse
import time

from lib import Stack, log, out_dir, write_csv, write_meta

EXP = "reprocessing"
OLD, NEW = "validator-rules.v1.yaml", "validator-rules.yaml"

CLEANUP = [
    # assertions made under other rule versions
    ("MATCH ()-[a:ASSERTS]->() WHERE a.validator_version <> $version DELETE a", "assertions"),
    # facts nobody asserts any more, with their SUBJECT/OBJECT edges
    ("MATCH (f:Fact) WHERE NOT ()-[:ASSERTS]->(f) DETACH DELETE f", "facts"),
    # direct entity edges without a remaining fact
    ("""MATCH (s:Entity)-[r]->(o:Entity)
        WHERE NOT EXISTS { MATCH (f:Fact {relation: type(r)})-[:SUBJECT]->(s) MATCH (f)-[:OBJECT]->(o) }
        DELETE r""", "direct_edges"),
    # entities no fact refers to
    ("MATCH (e:Entity) WHERE NOT ()-[:SUBJECT|OBJECT]->(e) DETACH DELETE e", "entities"),
]


def rules_version(rules_file: str) -> str:
    import yaml
    from lib import ROOT
    return str(yaml.safe_load((ROOT / "config" / rules_file).read_text())["version"])


def replay(stack: Stack, strategy: str, rules_file: str) -> dict:
    """Re-run the validator over the whole candidate-facts log with new rules."""
    t0 = time.time()
    llm_before = stack.mock_stats()["requests"]
    stack.compose("stop", "validator", capture=True)
    if strategy == "rebuild":
        stack.cypher("MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS")
    stack.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                  "--bootstrap-server", "kafka:9092", "--group", "validators", "--topic", "candidate-facts",
                  "--reset-offsets", "--to-earliest", "--execute", capture=True)
    stack.env["RULES_FILE"] = rules_file
    stack.apply("validator")                         # recreated with the new rules
    replay_s = stack.wait_drained(t0=t0)
    cleanup_s, removed = 0.0, {}
    if strategy == "in-place":
        t1 = time.time()
        version = rules_version(rules_file)
        for query, what in CLEANUP:
            with stack.driver.session() as s:
                c = s.run(query, version=version).consume().counters
                removed[what] = c.relationships_deleted if what in ("assertions", "direct_edges") else c.nodes_deleted
        cleanup_s = time.time() - t1
    return {"replay_s": round(replay_s, 2), "cleanup_s": round(cleanup_s, 2),
            "total_s": round(time.time() - t0, 2),
            "llm_calls_during_replay": stack.mock_stats()["requests"] - llm_before,
            **{f"removed_{k}": v for k, v in removed.items()}}


def ingest(stack: Stack, reports: int) -> float:
    stack.reset()
    t0 = time.time()
    stack.ingest("--recorded", "--limit", str(reports))
    return stack.wait_drained(t0=t0)


def run(args) -> None:
    write_meta(EXP, args=vars(args), old_rules=OLD, new_rules=NEW)
    Stack().compose("--profile", "jobs", "build", capture=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    env = {"EXTRACTOR_REPLICAS": args.extractors, "MOCK_LATENCY_MS": args.latency_ms,
           "MOCK_LATENCY_JITTER_MS": args.latency_ms // 4}
    for rep in range(1, args.repeats + 1):
        # reference: fresh ingestion with the new rules (calls the LLM for every chunk)
        ref = Stack({**env, "RULES_FILE": NEW})
        ingest_s = ingest(ref, args.reports)
        ref_ids, ref_counts = ref.fact_ids(), ref.graph_counts()
        ref.close()
        rows = [{"run_id": f"{stamp}-r{rep}-fresh", "strategy": "fresh-ingest-v2", "repeat": rep,
                 "total_s": round(ingest_s, 2), "llm_calls_during_replay": "", **ref_counts,
                 "same_facts_as_fresh": True}]
        for strategy in ("rebuild", "in-place"):
            stack = Stack({**env, "RULES_FILE": OLD})
            ingest(stack, args.reports)
            before = stack.graph_counts()
            res = replay(stack, strategy, NEW)
            ids = stack.fact_ids()
            row = {"run_id": f"{stamp}-r{rep}-{strategy}", "strategy": strategy, "repeat": rep,
                   **res, **stack.graph_counts(),
                   "facts_before_v1": before["facts"], "entities_before_v1": before["entities"],
                   "same_facts_as_fresh": ids == ref_ids,
                   "missing_vs_fresh": len(ref_ids - ids), "extra_vs_fresh": len(ids - ref_ids),
                   **stack.consistency_checks(),
                   "versions": ";".join(f"{r['v']}={r['n']}" for r in stack.cypher(
                       "MATCH ()-[a:ASSERTS]->() RETURN a.validator_version AS v, count(*) AS n ORDER BY v"))}
            stack.close()
            log(f"{strategy}: {row['total_s']} s, facts {row['facts_before_v1']} -> {row['facts']}, "
                f"same as fresh v2: {row['same_facts_as_fresh']}, LLM calls {row['llm_calls_during_replay']}")
            rows.append(row)
        write_csv(out_dir(EXP) / "runs.csv", [{"reports": args.reports, **r} for r in rows])
    log(f"done: {out_dir(EXP)}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="the experiment")
    r.add_argument("--reports", type=int, default=10)
    r.add_argument("--repeats", type=int, default=3)
    r.add_argument("--extractors", type=int, default=4)
    r.add_argument("--latency-ms", type=int, default=300)
    p = sub.add_parser("replay", help="re-validate the running system with other rules")
    p.add_argument("--strategy", choices=["rebuild", "in-place"], default="in-place")
    p.add_argument("--rules", default=NEW, help="file in config/")
    args = ap.parse_args()
    if args.cmd == "run":
        run(args)
    else:
        stack = Stack()
        log(f"replay ({args.strategy}, {args.rules}): {replay(stack, args.strategy, args.rules)}")
        stack.close()


if __name__ == "__main__":
    main()
