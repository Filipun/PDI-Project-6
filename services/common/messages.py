"""Message contracts of the Kafka topics.

    chunks           ChunkMsg       chunker   -> extractor
    candidate-facts  CandidateMsg   extractor -> validator   (raw LLM output, unparsed)
    facts            FactMsg        validator -> writer      (one valid, normalised fact)
    dlq              RejectedMsg    validator -> (inspection)
"""
from __future__ import annotations

import datetime as dt
import hashlib
from typing import Optional, TypeVar

from pydantic import BaseModel, Field

T = TypeVar("T", bound=BaseModel)


def utcnow() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


def encode(msg: BaseModel) -> bytes:
    return msg.model_dump_json().encode()


def decode(cls: type[T], raw: bytes) -> T:
    return cls.model_validate_json(raw)


def extraction_key(report_hash: str, chunk_id: int, model: str, prompt_version: str) -> str:
    """Identity of one LLM extraction: same key -> reuse the stored output."""
    return f"{report_hash}:{chunk_id}:{model}:{prompt_version}"


def fact_id(subject_key: str, relation: str, object_key: str) -> str:
    """Fact identity is based on normalised content, not on the extraction run."""
    return hashlib.sha256(f"{subject_key}|{relation}|{object_key}".encode()).hexdigest()[:32]


class ChunkMsg(BaseModel):
    report_id: str
    report_hash: str            # text_sha256 of the report
    source_url: Optional[str] = None
    chunk_id: int
    n_chunks: int
    text: str
    produced_at: str = Field(default_factory=utcnow)

    @property
    def chunk_key(self) -> str:
        return f"{self.report_id}:{self.chunk_id}"


class CandidateMsg(BaseModel):
    chunk: ChunkMsg             # carried along: the validator needs the chunk text for the evidence check
    model: str
    prompt_version: str
    extraction_key: str
    raw_output: str             # LLM response content, parsed by the validator
    from_store: bool            # True if the stored output was reused instead of calling the LLM
    llm_latency_ms: Optional[float] = None
    extracted_at: str = Field(default_factory=utcnow)


class Entity(BaseModel):
    type: str                   # ThreatActor, Malware, Tool, Vulnerability, Technique, Campaign
    name: str                   # canonical name after alias resolution
    key: str                    # "<type>|<normalised canonical name>"; uniqueness key in Neo4j
    raw_name: str               # name as the LLM wrote it
    attack_id: Optional[str] = None


class Provenance(BaseModel):
    report_id: str
    report_hash: str
    source_url: Optional[str] = None
    chunk_id: int
    model: str
    prompt_version: str
    extraction_key: str
    confidence: float
    evidence: str
    validator_version: str


class FactMsg(BaseModel):
    fact_id: str
    subject: Entity
    relation: str
    object: Entity
    provenance: Provenance
    validated_at: str = Field(default_factory=utcnow)


class RejectedMsg(BaseModel):
    stage: str = "validator"    # "validator" (a fact or output), "extractor" (the LLM call failed),
                                # "writer" (constraint violation of a non-idempotent write)
    reason: str                 # machine-readable code, e.g. evidence_not_found, llm_failed
    detail: str
    report_id: str
    chunk_id: int
    extraction_key: str
    model: str
    prompt_version: str
    validator_version: Optional[str] = None
    payload: str                # validator: the offending fact (JSON) or raw output; extractor: the ChunkMsg (JSON)
    rejected_at: str = Field(default_factory=utcnow)
