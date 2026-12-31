"""Graph statistics of the running system (required result 1): nodes and edges
per type, facts per report, share of rejected facts. Read-only: run it after
`make clean up ingest` has drained.

    make graph-stats    ->  experiments/results/graph/{nodes,edges,reports,summary}.csv
"""
from __future__ import annotations

import collections
import csv
import json
import statistics

from lib import Stack, log, out_dir, write_meta

EXP = "graph"


def write(path, rows: list[dict]) -> None:
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for r in rows for k in r)))
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    s = Stack()
    lag = s.lag()
    if any(lag.values()):
        log(f"warning: the pipeline has not drained yet ({lag})")
    nodes = s.cypher("MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS count ORDER BY count DESC")
    edges = s.cypher("MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS count ORDER BY count DESC")
    entity_types = s.cypher("""
        MATCH (e:Entity) RETURN e.type AS type, count(*) AS entities,
               sum(CASE WHEN e.attack_id IS NOT NULL THEN 1 ELSE 0 END) AS in_attack ORDER BY entities DESC""")
    reports = s.cypher("""
        MATCH (r:Report)
        OPTIONAL MATCH (r)-[:HAS_CHUNK]->(:Chunk)-[:ASSERTS]->(f:Fact)
        RETURN r.report_id AS report_id, count(DISTINCT f) AS facts ORDER BY facts DESC""")
    facts_by_relation = s.cypher("MATCH (f:Fact) RETURN f.relation AS relation, count(*) AS facts ORDER BY facts DESC")
    shared = s.cypher("""
        MATCH (f:Fact)<-[:ASSERTS]-(:Chunk)<-[:HAS_CHUNK]-(r:Report)
        WITH f, count(DISTINCT r) AS n RETURN n AS reports, count(*) AS facts ORDER BY reports""")

    # rejections: the facts topic holds every accepted fact message, the DLQ every rejected one
    ends = s.end_offsets()
    dlq = s.dlq()
    reasons = collections.Counter(f"{m.get('stage')}:{m.get('reason')}" for m in dlq)
    rejected_facts = sum(n for k, n in reasons.items() if k.startswith("validator:") and k != "validator:parse_error")
    accepted = ends["facts"]
    reports_ingested = len({m.get("report_id") for m in s.read_topic("chunks")})
    counts = s.graph_counts()
    published = s.cypher("MATCH (c:Chunk) RETURN count(c) AS n")[0]["n"]
    s.close()

    per_report = [r["facts"] for r in reports]
    summary = {
        "reports_ingested": reports_ingested, "chunks_published": ends["chunks"], "chunks_in_graph": published,
        "llm_outputs": ends["candidate-facts"],
        "facts_proposed": accepted + rejected_facts, "facts_accepted": accepted,
        "facts_rejected": rejected_facts,
        "rejected_share": round(rejected_facts / max(accepted + rejected_facts, 1), 3),
        "unparsable_outputs": reasons.get("validator:parse_error", 0),
        "chunks_dead_lettered_extractor": sum(n for k, n in reasons.items() if k.startswith("extractor:")),
        **{k: v for k, v in counts.items()},
        "reports_with_facts": sum(1 for x in per_report if x > 0),
        "facts_per_report_mean": round(statistics.mean(per_report), 2) if per_report else 0,
        "facts_per_report_median": statistics.median(per_report) if per_report else 0,
        "facts_per_report_min": min(per_report, default=0),
        "facts_per_report_max": max(per_report, default=0),
    }
    d = out_dir(EXP)
    write(d / "nodes.csv", nodes)
    write(d / "edges.csv", edges)
    write(d / "entity_types.csv", entity_types)
    write(d / "relations.csv", facts_by_relation)
    write(d / "reports.csv", reports)
    write(d / "facts_shared_by_reports.csv", shared)
    write(d / "dlq_reasons.csv", [{"reason": k, "count": n} for k, n in reasons.most_common()])
    write(d / "summary.csv", [summary])
    write_meta(EXP)
    log(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
