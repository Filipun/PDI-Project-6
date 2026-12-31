"""Plots and LaTeX tables for the report, from the raw measurements in
experiments/results/. Missing results are skipped.

    make plots   ->  docs/report/img/*.pdf, docs/report/generated/*.tex

Every number in the report's result tables comes from here: mean and min–max
over the repeats (the assignment asks for at least three).
"""
from __future__ import annotations

import collections
import csv
import re
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt   # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RES = ROOT / "experiments" / "results"
IMG = ROOT / "docs" / "report" / "img"
GEN = ROOT / "docs" / "report" / "generated"

# categorical slots in fixed order (validated palette), text inks, recessive grid
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
TEXT, TEXT2, GRID = "#191919", "#666666", "#e4e4e4"

plt.rcParams.update({
    "font.size": 9, "axes.edgecolor": TEXT2, "axes.labelcolor": TEXT, "xtick.color": TEXT2,
    "ytick.color": TEXT2, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False,
    "figure.dpi": 150, "savefig.bbox": "tight", "pdf.fonttype": 42,
})


def read(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def num(x) -> float:
    try:
        return float(x)
    except (TypeError, ValueError):
        return float("nan")


def agg(values: list[float]) -> tuple[float, float, float, float]:
    """mean, sd, min, max"""
    v = [x for x in values if x == x]
    if not v:
        return (float("nan"),) * 4
    return statistics.mean(v), (statistics.stdev(v) if len(v) > 1 else 0.0), min(v), max(v)


def fmt(m: float, lo: float, hi: float, d: int = 1) -> str:
    if m != m:
        return "--"
    if abs(hi - lo) < 10 ** -d / 2:
        return f"{m:.{d}f}"
    return f"{m:.{d}f} ({lo:.{d}f}--{hi:.{d}f})"


def tex_escape(s: str) -> str:
    return str(s).replace("_", r"\_").replace("&", r"\&").replace("%", r"\%")


def write_table(name: str, header: list[str], rows: list[list[str]], align: str) -> None:
    GEN.mkdir(parents=True, exist_ok=True)
    lines = [rf"\begin{{tabular}}{{@{{}}{align}@{{}}}}", r"\toprule",
             " & ".join(rf"\textbf{{{h}}}" for h in header) + r" \\", r"\midrule"]
    # Czech decimal comma
    lines += [" & ".join(re.sub(r"(\d)\.(\d)", r"\1{,}\2", str(c)) for c in r) + r" \\" for r in rows]
    lines += [r"\bottomrule", r"\end{tabular}", ""]
    (GEN / f"{name}.tex").write_text("\n".join(lines), encoding="utf-8")
    print(f"  table {name}.tex ({len(rows)} rows)")


def save(fig, name: str) -> None:
    IMG.mkdir(parents=True, exist_ok=True)
    fig.savefig(IMG / f"{name}.pdf")
    fig.savefig(IMG / f"{name}.png")
    plt.close(fig)
    print(f"  figure {name}.pdf")


# ---------------------------------------------------------------- backpressure
def goodput(r: dict) -> float:
    """Chunks extracted successfully per second of the extraction phase: a chunk dead-lettered
    after exhausting its retries also brings the lag down, but it was not processed."""
    return (num(r["chunks"]) - num(r["dlq_extractor"])) / num(r["extract_s"])


def backpressure() -> None:
    runs = read(RES / "backpressure" / "runs.csv")
    if not runs:
        return
    print("backpressure")
    rates = sorted({num(r["rate_limit_rps"]) for r in runs})
    reps = sorted({int(r["replicas"]) for r in runs})
    latency = num(runs[0]["latency_ms"]) / 1000
    g = collections.defaultdict(list)
    for r in runs:
        g[(num(r["rate_limit_rps"]), int(r["replicas"]))].append(r)
    label = lambda rate: "bez limitu" if rate == 0 else f"limit {rate:g} req/s"   # noqa: E731

    fig, ax = plt.subplots(figsize=(5.2, 3.0))
    for i, rate in enumerate(rates):
        xs, ms, lo, hi = [], [], [], []
        for n in reps:
            m, _, a, b = agg([goodput(r) for r in g[(rate, n)]])
            xs.append(n), ms.append(m), lo.append(m - a), hi.append(b - m)
        ax.errorbar(xs, ms, yerr=[lo, hi], color=SERIES[i], lw=2, marker="o", ms=5, capsize=3,
                    label=label(rate), zorder=3)
        ax.annotate(label(rate), (xs[-1], ms[-1]), xytext=(6, 0), textcoords="offset points",
                    va="center", color=TEXT, fontsize=8)
        ideal = [n / latency if rate == 0 else min(n / latency, rate) for n in reps]
        ax.plot(reps, ideal, color=TEXT2, lw=0.8, ls="--", zorder=2)
    ax.plot([], [], color=TEXT2, lw=0.8, ls="--", label="teoretické maximum")
    ax.set_xscale("log", base=2)
    ax.set_xticks(reps, [str(n) for n in reps])
    ax.set_xlabel("počet extraktorů")
    ax.set_ylabel("úspěšně extrahované chunky/s")
    ax.legend(loc="upper left", fontsize=8)
    ax.set_xlim(reps[0] * 0.8, reps[-1] * 1.9)
    save(fig, "backpressure_throughput")

    # lag over time, first repeat, one panel per rate limit
    lag = read(RES / "backpressure" / "lag.csv")
    first = {}
    for r in runs:
        k = (num(r["rate_limit_rps"]), int(r["replicas"]))
        if k not in first or int(r["repeat"]) < int(first[k]["repeat"]):
            first[k] = r
    fig, axes = plt.subplots(1, len(rates), figsize=(6.4, 2.6), sharey=True, squeeze=False)
    for j, rate in enumerate(rates):
        ax = axes[0][j]
        for i, n in enumerate(reps):
            rid = first.get((rate, n), {}).get("run_id")
            pts = [(num(x["t"]), num(x["lag_extractors"])) for x in lag if x["run_id"] == rid]
            if not pts:
                continue
            t0 = pts[0][0]
            ax.plot([p[0] - t0 for p in pts], [p[1] for p in pts], color=SERIES[i % len(SERIES)], lw=2,
                    label=f"{n}×")
        ax.set_title(label(rate), fontsize=9, color=TEXT)
        ax.set_xlabel("čas od začátku [s]")
        if j == 0:
            ax.set_ylabel("lag skupiny extractors [zprávy]")
    axes[0][-1].legend(title="extraktory", fontsize=8, title_fontsize=8, loc="upper right")
    save(fig, "backpressure_lag")

    rows = []
    for rate in rates:
        for n in reps:
            rs = g[(rate, n)]
            thr = agg([num(r["extract_chunks_per_s"]) for r in rs])
            good = agg([goodput(r) for r in rs])
            drain = agg([num(r["drain_s"]) for r in rs])
            mlag = agg([num(r["max_lag_extractors"]) for r in rs])
            e429 = agg([num(r["llm_429"]) / max(num(r["llm_requests"]), 1) * 100 for r in rs])
            dlq = agg([num(r["dlq_extractor"]) for r in rs])
            rows.append([label(rate), str(n), str(len(rs)), fmt(thr[0], thr[2], thr[3], 2),
                         fmt(good[0], good[2], good[3], 2), fmt(drain[0], drain[2], drain[3], 0), fmt(mlag[0], mlag[2], mlag[3], 0),
                         fmt(e429[0], e429[2], e429[3], 0), fmt(dlq[0], dlq[2], dlq[3], 0)])
    write_table("backpressure", ["LLM", "extr.", "n", "chunky/s", "úspěšně/s", "doba [s]", "max. lag", "429 [\\%]", "DLQ"],
                rows, "llrrrrrrr")


# ---------------------------------------------------------------- duplicates
CONFIG_LABEL = {
    "all_on": "vše zapnuto", "no_store": "bez úložiště", "no_merge": "CREATE",
    "no_constraints_2writers": "bez constraintů, 2 writery", "all_off": "vše vypnuto",
}
FAULT_LABEL = {"none": "žádná", "extractor": "extraktor", "validator": "validátor", "writer": "writer"}


def duplicates() -> None:
    runs = read(RES / "duplicates" / "runs.csv")
    if not runs:
        return
    print("duplicates")
    g = collections.defaultdict(list)
    for r in runs:
        g[(r["config"], r["fault"])].append(r)
    order = [c for c in CONFIG_LABEL if any(k[0] == c for k in g)]
    faults = [f for f in FAULT_LABEL if any(k[1] == f for k in g)]
    rows = []
    for c in order:
        for f in faults:
            rs = g.get((c, f))
            if not rs:
                continue
            cell = lambda col, d=0: fmt(*[agg([num(r[col]) for r in rs])[i] for i in (0, 2, 3)], d)  # noqa: E731
            rows.append([CONFIG_LABEL[c], FAULT_LABEL[f], cell("restarts_extractor") if f == "extractor"
                         else cell("restarts_writer") if f == "writer" else cell("restarts_validator") if f == "validator" else "0",
                         cell("dup_entities"), cell("dup_facts"), cell("dup_edges"), cell("dup_assertions"),
                         cell("divergent_chunks"), cell("dlq_writer"), cell("facts")])
    write_table("duplicates", ["konfigurace", "pád", "pády", "entity", "fakty", "hrany",
                               "ASSERTS", "odliš.", "DLQ", "fakty"],
                rows, "llrrrrrrrr")


# ---------------------------------------------------------------- reprocessing
def reprocessing() -> None:
    runs = read(RES / "reprocessing" / "runs.csv")
    if not runs:
        return
    print("reprocessing")
    names = {"fresh-ingest-v2": "nová ingesce s v2 (reference)", "rebuild": "rebuild (smazat a přehrát)",
             "in-place": "in-place (přehrát a uklidit)"}
    rows = []
    for st in names:
        rs = [r for r in runs if r["strategy"] == st]
        if not rs:
            continue
        t = agg([num(r["total_s"]) for r in rs])
        same = sum(r["same_facts_as_fresh"] == "True" for r in rs)
        llm = agg([num(r.get("llm_calls_during_replay")) for r in rs])
        cons_cols = ["facts_without_provenance", "facts_missing_endpoints", "facts_missing_direct_edge",
                     "orphan_entities"]
        cons = sum(num(r.get(c)) for r in rs for c in cons_cols if r.get(c) not in (None, ""))
        facts = agg([num(r["facts"]) for r in rs])
        before = agg([num(r.get("facts_before_v1")) for r in rs])
        rows.append([names[st], str(len(rs)), fmt(t[0], t[2], t[3], 1),
                     fmt(before[0], before[2], before[3], 0) if st != "fresh-ingest-v2" else "--",
                     fmt(facts[0], facts[2], facts[3], 0), f"{same}/{len(rs)}",
                     fmt(llm[0], llm[2], llm[3], 0) if st != "fresh-ingest-v2" else "--",
                     "--" if st == "fresh-ingest-v2" else f"{cons:.0f}"])
    write_table("reprocessing", ["strategie", "n", "doba [s]", "fakty v1", "fakty v2", "shoda s ref.",
                                 "volání LLM", "nekonzist."], rows, "p{.3\\linewidth}rrrrrrr")


# ---------------------------------------------------------------- quality
REASON_LABEL = {
    "generic_entity": "obecné jméno (v2)", "unknown_entity": "neznámá entita ATT\\&CK",
    "invalid_signature": "nepovolená dvojice typů", "evidence_not_found": "citace není v textu",
    "self_loop": "smyčka (subjekt = objekt)", "parse_error": "nevalidní JSON", "invalid_cve": "neplatné CVE",
    "unknown_relation": "neznámá relace", "schema_violation": "porušení schématu",
    "low_confidence": "nízká jistota", "missing_evidence": "chybí citace", "invalid_name": "neplatné jméno",
    "unknown_entity_type": "neznámý typ entity",
}


def quality() -> None:
    summary = read(RES / "quality" / "summary.csv")
    reasons = read(RES / "quality" / "reasons.csv")
    prec = read(RES / "quality" / "precision.csv")
    if summary:
        print("quality")
        by = collections.defaultdict(dict)
        for r in reasons:
            by[r["reason"]][r["rules"]] = int(r["count"])
        order = sorted(by, key=lambda k: -max(by[k].values()))
        total = {s["rules"]: int(s["proposed_facts"]) for s in summary}
        rows = []
        for k in order:
            cells = []
            for rs in ("v1", "v2"):
                n = by[k].get(rs, 0)
                share = f" ({n / total[rs] * 100:.1f}\\,\\%)" if total.get(rs) else ""
                cells.append(f"{n}{share}" if n else "--")
            rows.append([REASON_LABEL.get(k, tex_escape(k)), f"\\texttt{{{tex_escape(k)}}}", *cells])
        acc = {s["rules"]: s for s in summary}
        rows.insert(0, [r"\textbf{navrženo modelem}", "", *[acc[r]["proposed_facts"] for r in ("v1", "v2")]])
        rows.append([r"\textbf{přijato}", "", *[f"{acc[r]['accepted_facts']} ({float(acc[r]['acceptance_rate']) * 100:.1f}\\,\\%)"
                                                for r in ("v1", "v2")]])
        rows.append(["duplicity v jednom výstupu", "", *[acc[r]["duplicates_in_output"] for r in ("v1", "v2")]])
        rows.append([r"\textbf{unikátní fakty}", "", *[acc[r]["distinct_facts"] for r in ("v1", "v2")]])
        write_table("quality_reasons", ["důvod zamítnutí", "kód", "v1", "v2"], rows, "llrr")

        fig, ax = plt.subplots(figsize=(5.6, 2.9))
        ks = [k for k in order if k != "unknown_relation"][::-1]
        y = range(len(ks))
        h = 0.38
        for i, rs in enumerate(("v1", "v2")):
            vals = [by[k].get(rs, 0) for k in ks]
            ax.barh([j + (h / 2 + 0.02) * (1 if i == 0 else -1) for j in y], vals, height=h, color=SERIES[i],
                    label=f"pravidla {rs}", zorder=3)
            for j, v in zip(y, vals):
                if v:
                    ax.annotate(str(v), (v, j + (h / 2 + 0.02) * (1 if i == 0 else -1)), xytext=(3, 0),
                                textcoords="offset points", va="center", fontsize=7, color=TEXT2)
        ax.set_yticks(list(y), [REASON_LABEL.get(k, k).replace("\\&", "&") for k in ks])
        ax.set_xlabel("počet zamítnutých faktů")
        ax.grid(axis="y", visible=False)
        ax.legend(loc="lower right", fontsize=8)
        save(fig, "quality_reasons")
    if prec:
        stages = {"raw": "surový výstup LLM", "v1": "po validaci v1", "v2": "po validaci a normalizaci v2"}
        rows = [[stages[p["stage"]], p["labelled"], p["correct"], f"{float(p['precision']) * 100:.1f}\\,\\%",
                 f"{float(p['recall_vs_raw']) * 100:.1f}\\,\\%"] for p in prec if p["stage"] in stages]
        write_table("precision", ["fáze", "faktů", "správně", "přesnost", "zachováno správných"], rows, "lrrrr")
        rej = [p for p in prec if p["stage"].startswith("v2 rejected:")]
        rows = [[f"\\texttt{{{tex_escape(p['stage'].split(': ')[1])}}}", p["labelled"], p["correct"]] for p in rej]
        write_table("false_rejections", ["pravidlo v2", "zamítnuto", "z toho správných"], rows, "lrr")


# ---------------------------------------------------------------- graph
LABEL_CZ = {"Entity": "Entity (celkem)", "Fact": "Fact", "Chunk": "Chunk", "Report": "Report"}


def graph() -> None:
    summary = read(RES / "graph" / "summary.csv")
    if not summary:
        return
    print("graph")
    s = summary[0]
    nodes = read(RES / "graph" / "nodes.csv")
    edges = read(RES / "graph" / "edges.csv")
    ent = {r["type"]: r for r in read(RES / "graph" / "entity_types.csv")}
    rows = []
    for n in nodes:
        lab = n["label"]
        extra = ent[lab]["in_attack"] if lab in ent else ""
        rows.append(["uzel", tex_escape(lab), n["count"], extra])
    for e in edges:
        rows.append(["hrana", tex_escape(e["type"]), e["count"], ""])
    write_table("graph_counts", ["druh", "typ", "počet", "v ATT\\&CK"], rows, "llrr")
    rows = [
        ["reporty zpracované / s alespoň jedním faktem", f"{s['reports_ingested']} / {s['reports_with_facts']}"],
        ["chunky (zprávy v tématu chunks)", s["chunks_published"]],
        ["navržené fakty (LLM)", s["facts_proposed"]],
        ["přijaté zprávy faktů / zamítnuté fakty", f"{s['facts_accepted']} / {s['facts_rejected']}"],
        ["podíl zamítnutých faktů", f"{float(s['rejected_share']) * 100:.1f}\\,\\%"],
        ["výstupy LLM, které nejsou JSON", s["unparsable_outputs"]],
        ["unikátní fakty v grafu", s["facts"]],
        ["fakty na report: průměr / medián / max", f"{s['facts_per_report_mean']} / {s['facts_per_report_median']} / {s['facts_per_report_max']}"],
    ]
    write_table("graph_summary", ["veličina", "hodnota"], rows, "lr")


def main() -> None:
    for f in (graph, quality, backpressure, duplicates, reprocessing):
        f()


if __name__ == "__main__":
    main()
