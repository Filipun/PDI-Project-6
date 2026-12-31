"""Deterministic chunking. The chunker service and scripts/record_llm.py must
produce identical chunks, otherwise recorded LLM responses do not match."""
from __future__ import annotations

import re

SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"“(])")


def _split_long(block: str, max_chars: int) -> list[str]:
    parts, cur = [], ""
    for sent in SENTENCE_END.split(block):
        while len(sent) > max_chars:          # a single huge "sentence" (e.g. IOC list)
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(sent[:max_chars])
            sent = sent[max_chars:]
        if cur and len(cur) + 1 + len(sent) > max_chars:
            parts.append(cur)
            cur = sent
        else:
            cur = f"{cur} {sent}" if cur else sent
    if cur:
        parts.append(cur)
    return parts


def chunk_text(text: str, max_chars: int = 2000) -> list[str]:
    """Greedily pack paragraphs (blocks separated by a blank line) into chunks of
    at most max_chars. Paragraphs are never merged across a heading boundary
    if that would exceed the limit; longer paragraphs are split at sentences."""
    blocks: list[str] = []
    for block in re.split(r"\n\s*\n", text):
        block = block.strip()
        if not block:
            continue
        blocks.extend(_split_long(block, max_chars) if len(block) > max_chars else [block])

    chunks, cur = [], ""
    for block in blocks:
        starts_section = block.startswith("#")
        if cur and (len(cur) + 2 + len(block) > max_chars or (starts_section and len(cur) > max_chars // 2)):
            chunks.append(cur)
            cur = block
        else:
            cur = f"{cur}\n\n{block}" if cur else block
    if cur:
        chunks.append(cur)
    return chunks
