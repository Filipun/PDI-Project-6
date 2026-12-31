"""Validation & quality experiment: what does each validation step remove, and
how precise is the result? Runs offline over the recorded LLM output with the
same validator code as the pipeline (services/validator/logic.py), once per
rule set, so the numbers are exactly reproducible without Docker.

    .venv/bin/python experiments/quality.py                  # statistics + labelling sheet
    .venv/bin/python experiments/quality.py --label-reports 8

Steps:
 1. statistics per rule set -> experiments/results/quality/{summary,reasons,relations}.csv
 2. labelling sheet eval/labels.csv: every fact the LLM proposed for a fixed
    random sample of reports, with the verdict of each rule set. Fill the column
    `correct` with 1 (the fact is stated in the evidence and the types are right)
    or 0, optionally `note`. An existing sheet is never overwritten.
 3. with labels filled: precision per pipeline stage
    -> experiments/results/quality/precision.csv
       stage raw       = everything the LLM proposed (parsable)
       stage v1 / v2   = what that rule set accepts
       recall_vs_raw   = correct facts kept / correct facts proposed
"""
from __future__ import annotations

import argparse
import collections
import csv
import json
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services"))

from common.chunking import chunk_text                      # noqa: E402
from common.messages import CandidateMsg, ChunkMsg          # noqa: E402
from common.normalise import AliasResolver                  # noqa: E402
from common.prompt import PROMPT_VERSION, build_messages, request_hash   # noqa: E402
from validator.logic import Reject, Rules, Validator        # noqa: E402

from lib import dotenv_value, log, out_dir, write_meta      # noqa: E402

EXP = "quality"
RULESETS = {"v1": "validator-rules.v1.yaml", "v2": "validator-rules.yaml"}
LABELS = ROOT / "eval" / "labels.csv"
LABEL_FIELDS = ["id", "report_id", "chunk_id", "subject_type", "subject", "relation", "object_type", "object",
                "evidence", "v1", "v2", "v2_subject", "v2_object", "correct", "note"]


def load_chunks(model: str) -> list[tuple[ChunkMsg, str]]:
    """(chunk, recorded LLM output) for every fully recorded report."""
    rec = {}
    for path in (ROOT / "recordings" / model).glob("*.jsonl"):
        for line in path.open(encoding="utf-8"):
            r = json.loads(line)
            rec[r["request_hash"]] = r["content"]
    out = []
    for line in (ROOT / "data/corpus/reports.jsonl").open(encoding="utf-8"):
        rep = json.loads(line)
        texts = chunk_text(rep["text"], int(dotenv_value("CHUNK_MAX_CHARS", "2000")))
        hashes = [request_hash(build_messages(t)) for t in texts]
        if all(h in rec for h in hashes):
            out += [(ChunkMsg(report_id=rep["report_id"], report_hash=rep["text_sha256"], chunk_id=i,
                              n_chunks=len(texts), text=t), rec[h]) for i, (t, h) in enumerate(zip(texts, hashes))]
    return out


def candidate(chunk: ChunkMsg, output: str, model: str) -> CandidateMsg:
    return CandidateMsg(chunk=chunk, model=model, prompt_version=PROMPT_VERSION,
                        extraction_key=f"{chunk.report_hash}:{chunk.chunk_id}", raw_output=output, from_store=True)


def raw_facts(output: str) -> list | None:
    try:
        data = json.loads(output)
    except json.JSONDecodeError:
        return None
    facts = data.get("facts") if isinstance(data, dict) else data
    return facts if isinstance(facts, list) else None


def statistics(chunks, validators, model) -> None:
    summary, reasons, relations = [], [], []
    n_raw = sum(len(raw_facts(o) or []) for _, o in chunks)
    for name, v in validators.items():
        rej, rel, accepted, ids, dup, parse = collections.Counter(), collections.Counter(), 0, set(), 0, 0
        for chunk, output in chunks:
            res = v.validate(candidate(chunk, output, model))
            for r in res.rejected:
                rej[r.reason] += 1
                parse += r.reason == "parse_error"
            for f in res.facts:
                rel[f"{f.subject.type} -{f.relation}-> {f.object.type}"] += 1
                ids.add(f.fact_id)
            accepted += len(res.facts)
            dup += res.duplicates_in_output
        fact_rejections = sum(n for k, n in rej.items() if k not in ("parse_error", "schema_violation"))
        summary.append({"rules": name, "rules_version": v.rules.version, "reports": len({c.report_id for c, _ in chunks}),
                        "chunks": len(chunks), "unparsable_outputs": parse, "proposed_facts": n_raw,
                        "rejected_facts": fact_rejections, "duplicates_in_output": dup, "accepted_facts": accepted,
                        "acceptance_rate": round(accepted / n_raw, 3), "distinct_facts": len(ids)})
        reasons += [{"rules": name, "reason": k, "count": n} for k, n in rej.most_common()]
        relations += [{"rules": name, "signature": k, "count": n} for k, n in rel.most_common()]
        log(f"{name}: {accepted}/{n_raw} accepted, rejected {dict(rej.most_common())}")
    d = out_dir(EXP)
    for fname, rows in (("summary.csv", summary), ("reasons.csv", reasons), ("relations.csv", relations)):
        with (d / fname).open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)


def verdict(v: Validator, raw: object, cand: CandidateMsg) -> tuple[str, str, str]:
    try:
        f = v.fact(raw, cand)
        return "accepted", f.subject.name, f.object.name
    except Reject as r:
        return r.reason, "", ""


def labelling_sheet(chunks, validators, model, n_reports: int, seed: int) -> None:
    if LABELS.exists():
        log(f"{LABELS.relative_to(ROOT)} exists, not overwritten")
        return
    # sample only reports where the LLM proposed at least one fact: a report without facts has nothing to label
    reports = sorted({c.report_id for c, out in chunks if any(isinstance(r, dict) for r in raw_facts(out) or [])})
    sample = set(random.Random(seed).sample(reports, min(n_reports, len(reports))))
    rows = []
    for chunk, output in chunks:
        if chunk.report_id not in sample:
            continue
        for raw in raw_facts(output) or []:
            if not isinstance(raw, dict):
                continue
            cand = candidate(chunk, output, model)
            s, o = raw.get("subject") or {}, raw.get("object") or {}
            v1, _, _ = verdict(validators["v1"], raw, cand)
            v2, s2, o2 = verdict(validators["v2"], raw, cand)
            rows.append({"id": len(rows) + 1, "report_id": chunk.report_id, "chunk_id": chunk.chunk_id,
                         "subject_type": s.get("type"), "subject": s.get("name"), "relation": raw.get("relation"),
                         "object_type": o.get("type"), "object": o.get("name"), "evidence": raw.get("evidence"),
                         "v1": v1, "v2": v2, "v2_subject": s2, "v2_object": o2, "correct": "", "note": ""})
    LABELS.parent.mkdir(exist_ok=True)
    with LABELS.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=LABEL_FIELDS)
        w.writeheader()
        w.writerows(rows)
    log(f"labelling sheet: {LABELS.relative_to(ROOT)} ({len(rows)} facts from {len(sample)} reports: {sorted(sample)})")


def precision() -> None:
    if not LABELS.exists():
        return
    rows = [r for r in csv.DictReader(LABELS.open()) if r["correct"].strip() in ("0", "1")]
    if not rows:
        log("no labels yet: fill the column `correct` in eval/labels.csv (1 = correct, 0 = wrong)")
        return
    correct_raw = sum(r["correct"] == "1" for r in rows)
    out = []
    for stage in ("raw", "v1", "v2"):
        kept = rows if stage == "raw" else [r for r in rows if r[stage] == "accepted"]
        ok = sum(r["correct"] == "1" for r in kept)
        out.append({"stage": stage, "labelled": len(kept), "correct": ok,
                    "precision": round(ok / len(kept), 3) if kept else "",
                    "recall_vs_raw": round(ok / correct_raw, 3) if correct_raw else ""})
    # what the rules removed: how many of the rejected facts were actually correct?
    for stage in ("v1", "v2"):
        by_reason = collections.defaultdict(lambda: [0, 0])
        for r in rows:
            if r[stage] != "accepted":
                by_reason[r[stage]][0] += 1
                by_reason[r[stage]][1] += r["correct"] == "1"
        out += [{"stage": f"{stage} rejected: {k}", "labelled": n, "correct": c,
                 "precision": round(c / n, 3), "recall_vs_raw": ""} for k, (n, c) in sorted(by_reason.items())]
    with (out_dir(EXP) / "precision.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0]))
        w.writeheader()
        w.writerows(out)
    for r in out[:3]:
        log(f"precision {r['stage']}: {r['precision']} ({r['correct']}/{r['labelled']}), recall vs raw {r['recall_vs_raw']}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--model", default=dotenv_value("LLM_MODEL", "gemini-3.5-flash-lite"),
                    help="recordings/<model>/ to evaluate")
    ap.add_argument("--label-reports", type=int, default=10, help="reports in the labelling sample")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    aliases = AliasResolver(ROOT / dotenv_value("ALIAS_INDEX_PATH", "data/aliases/alias_index.json"))
    validators = {k: Validator(Rules.load(ROOT / "config" / f), aliases) for k, f in RULESETS.items()}
    chunks = load_chunks(args.model)
    if not chunks:
        sys.exit(f"no fully recorded report in recordings/{args.model}/")
    write_meta(EXP, args=vars(args), rulesets=RULESETS, alias_version=aliases.version)
    statistics(chunks, validators, args.model)
    labelling_sheet(chunks, validators, args.model, args.label_reports, args.seed)
    precision()


if __name__ == "__main__":
    main()
