"""Chunker: reads reports from the corpus, splits them into chunks and publishes
one message per chunk to the "chunks" topic. Runs as a one-shot job:

    docker compose run --rm chunker                      # whole corpus
    docker compose run --rm chunker --limit 10
    docker compose run --rm chunker --report aa23-025a   # live demo: one report
    docker compose run --rm chunker --recorded           # only reports whose every chunk
                                                         # has a recorded LLM response (mock)
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from common import config
from common.chunking import chunk_text
from common.kafka_io import make_producer
from common.logging_setup import setup
from common.messages import ChunkMsg, encode
from common.prompt import build_messages, request_hash

log = setup("chunker")


def recorded_hashes(root: Path) -> set[str]:
    hashes: set[str] = set()
    for path in root.rglob("*.jsonl"):
        with path.open(encoding="utf-8") as f:
            hashes.update(json.loads(line)["request_hash"] for line in f)
    return hashes


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--corpus", default="/data/corpus/reports.jsonl")
    ap.add_argument("--limit", type=int, help="first N reports only")
    ap.add_argument("--report", action="append", help="only these report ids (repeatable)")
    ap.add_argument("--recorded", action="store_true",
                    help="only reports with a recorded LLM response for every chunk (see --recordings)")
    ap.add_argument("--recordings", default="/recordings")
    args = ap.parse_args()
    recorded = recorded_hashes(Path(args.recordings)) if args.recorded else None
    n_skipped = 0

    producer = make_producer("chunker")
    n_reports = n_chunks = 0
    with Path(args.corpus).open(encoding="utf-8") as f:
        for line in f:
            report = json.loads(line)
            if args.report and report["report_id"] not in args.report:
                continue
            chunks = chunk_text(report["text"], config.CHUNK_MAX_CHARS)
            if recorded is not None and any(request_hash(build_messages(t)) not in recorded for t in chunks):
                n_skipped += 1
                continue
            for i, text in enumerate(chunks):
                msg = ChunkMsg(
                    report_id=report["report_id"],
                    report_hash=report["text_sha256"],
                    source_url=report.get("source_url"),
                    chunk_id=i,
                    n_chunks=len(chunks),
                    text=text,
                )
                key = msg.report_id if config.CHUNK_KEY_MODE == "report" else msg.chunk_key
                producer.produce(config.TOPIC_CHUNKS, key=key.encode(), value=encode(msg))
                producer.poll(0)
            n_reports += 1
            n_chunks += len(chunks)
            if args.limit and n_reports >= args.limit:
                break
    producer.flush()
    log.info("published %d chunks of %d reports to %s%s", n_chunks, n_reports, config.TOPIC_CHUNKS,
             f" ({n_skipped} reports skipped: not fully recorded)" if recorded is not None else "")


if __name__ == "__main__":
    main()
