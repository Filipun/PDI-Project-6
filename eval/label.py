"""Interactive labelling of eval/labels.csv in the terminal.

    make label            (or .venv/bin/python eval/label.py)

Shows one proposed fact at a time with its evidence and the surrounding text
of the report chunk, and writes the answer into the column `correct` right
away, so it can be stopped and resumed at any time. Starts at the first
unlabelled fact. The validator verdicts (v1, v2) are not shown on purpose:
the label judges the fact, not the validator.
"""
from __future__ import annotations

import csv
import json
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services"))
sys.path.insert(0, str(ROOT / "experiments"))

from common.chunking import chunk_text   # noqa: E402
from lib import dotenv_value             # noqa: E402

LABELS = ROOT / "eval" / "labels.csv"
CORPUS = ROOT / "data" / "corpus" / "reports.jsonl"
CONTEXT = 350   # characters of chunk text shown before and after the evidence

B, DIM, RST = "\033[1m", "\033[2m", "\033[0m"
YEL, CYA, GRN, RED, MAG = "\033[33m", "\033[36m", "\033[32m", "\033[31m", "\033[35m"

HELP = f"""{DIM}1 = correct   0 = wrong   s = skip   b = back   n = note   c = whole chunk   q = quit{RST}"""
RULES = f"""{DIM}correct (1) = a reader of the evidence would write down this exact triple:
  the relation is stated, subject and object are real names (not "threat actor", "ransomware"),
  the types are right (Mimikatz = Tool, PowerShell / T1059 = Technique, CVE-... = Vulnerability){RST}"""


def load_techniques() -> dict[str, tuple[str, str]]:
    """ATT&CK technique id -> (full name, first sentence of the description), from the raw STIX bundle."""
    out: dict[str, tuple[str, str]] = {}
    for path in sorted((ROOT / "data" / "raw" / "attack").glob("*.json")):
        for o in json.loads(path.read_text(encoding="utf-8")).get("objects", []):
            if o.get("type") != "attack-pattern":
                continue
            ids = [r["external_id"] for r in o.get("external_references", []) if r.get("source_name") == "mitre-attack"]
            if not ids:
                continue
            desc = re.sub(r"\(Citation:[^)]*\)", "", o.get("description", ""))
            desc = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", desc).strip()
            out[ids[0]] = (o["name"], re.split(r"(?<=\.)\s", desc, maxsplit=1)[0])
    for tid, (name, desc) in list(out.items()):      # sub-techniques: "Parent: Child"
        if "." in tid and tid.split(".")[0] in out:
            out[tid] = (f"{out[tid.split('.')[0]][0]}: {name}", desc)
    return out


def explain(etype: str, name: str, techniques: dict) -> str:
    """One line per ATT&CK technique id in the name (the validator resolves ids, the text rarely contains them)."""
    if etype != "Technique":
        return ""
    lines = []
    for tid in re.findall(r"\bT\d{4}(?:\.\d{3})?\b", name or "", re.I):
        n, d = techniques.get(tid.upper(), ("not in ATT&CK Enterprise (old or invented id)", ""))
        lines.append(f"  {'':>13}  {DIM}= {tid.upper()} {B}{n}{RST}{DIM}{': ' + d if d else ''}{RST}")
    return "\n".join(lines)


def load_chunks(report_ids: set[str]) -> dict[tuple[str, int], str]:
    size = int(dotenv_value("CHUNK_MAX_CHARS", "2000"))
    out = {}
    for line in CORPUS.open(encoding="utf-8"):
        rep = json.loads(line)
        if rep["report_id"] in report_ids:
            for i, t in enumerate(chunk_text(rep["text"], size)):
                out[(rep["report_id"], i)] = t
    return out


def find(evidence: str, text: str) -> tuple[int, int] | None:
    """Position of the evidence in the chunk, tolerant of whitespace and elisions."""
    parts = [p for p in re.split(r"\s*(?:\[\s*(?:\.\.\.|…)\s*\]|\.\.\.|…)\s*", evidence or "") if p.strip()]
    spans = []
    for p in parts:
        pat = r"\s+".join(re.escape(w) for w in p.split())
        m = re.search(pat, text, re.I)
        if m:
            spans.append(m.span())
    if not spans:
        return None
    return min(s for s, _ in spans), max(e for _, e in spans)


def context(evidence: str, text: str, full: bool = False) -> str:
    pos = find(evidence, text)
    if pos is None:
        body = text if full else text[: 2 * CONTEXT]
        return f"{RED}(evidence not found literally in the chunk){RST}\n{DIM}{body}{RST}"
    s, e = pos
    a, z = (0, len(text)) if full else (max(0, s - CONTEXT), min(len(text), e + CONTEXT))
    pre = "…" if a > 0 else ""
    post = "…" if z < len(text) else ""
    return f"{DIM}{pre}{text[a:s]}{RST}{YEL}{B}{text[s:e]}{RST}{DIM}{text[e:z]}{post}{RST}"


def save(rows: list[dict], fields: list[str]) -> None:
    tmp = LABELS.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    os.replace(tmp, LABELS)


def show(i: int, rows: list[dict], chunks: dict, techniques: dict, full: bool = False) -> None:
    r = rows[i]
    done = sum(1 for x in rows if x["correct"].strip() in ("0", "1"))
    text = chunks.get((r["report_id"], int(r["chunk_id"])), "")
    print("\033[2J\033[H", end="")     # clear screen
    print(f"{DIM}fact {i + 1}/{len(rows)}   labelled {done}/{len(rows)}   "
          f"report {r['report_id']} chunk {r['chunk_id']}{RST}\n")
    print(f"  {CYA}{r['subject_type']:>13}{RST}  {B}{r['subject']}{RST}")
    if x := explain(r["subject_type"], r["subject"], techniques):
        print(x)
    print(f"  {'':>13}  {MAG}{B}── {r['relation']} ──▶{RST}")
    print(f"  {CYA}{r['object_type']:>13}{RST}  {B}{r['object']}{RST}")
    if x := explain(r["object_type"], r["object"], techniques):
        print(x)
    print()
    print(f"{B}evidence:{RST} \"{r['evidence']}\"\n")
    print(f"{B}in the report:{RST}")
    print(context(r["evidence"], text, full) + "\n")
    cur = r["correct"].strip()
    if cur:
        print(f"current label: {GRN if cur == '1' else RED}{cur}{RST}" + (f"   note: {r['note']}" if r["note"] else ""))
    print(RULES)
    print(HELP)


def main() -> None:
    if not LABELS.exists():
        sys.exit("eval/labels.csv does not exist: run `make exp-quality` first")
    with LABELS.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fields = list(reader.fieldnames or [])
        rows = list(reader)
    chunks = load_chunks({r["report_id"] for r in rows})
    techniques = load_techniques()
    i = next((k for k, r in enumerate(rows) if r["correct"].strip() not in ("0", "1")), 0)
    full = False
    while 0 <= i < len(rows):
        show(i, rows, chunks, techniques, full)
        full = False
        try:
            key = input("> ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            break
        if key in ("1", "0"):
            rows[i]["correct"] = key
            save(rows, fields)
            i += 1
        elif key == "s":
            i += 1
        elif key == "b":
            i = max(0, i - 1)
        elif key == "c":
            full = True
        elif key == "n":
            rows[i]["note"] = input("note: ").strip()
            save(rows, fields)
        elif key == "q":
            break
    done = [r for r in rows if r["correct"].strip() in ("0", "1")]
    ok = sum(r["correct"].strip() == "1" for r in done)
    print(f"\nlabelled {len(done)}/{len(rows)} ({ok} correct, {len(done) - ok} wrong). Saved to eval/labels.csv.")
    if len(done) == len(rows):
        print("All done: run `make exp-quality` for the precision table.")
    else:
        print("Run `make label` again to continue where you stopped.")


if __name__ == "__main__":
    main()
