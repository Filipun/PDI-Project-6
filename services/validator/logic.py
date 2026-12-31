"""Validation and normalisation of raw LLM output (pure functions, no Kafka;
unit-tested in tests/test_validator.py)."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml

from common.messages import CandidateMsg, Entity, FactMsg, Provenance, RejectedMsg, fact_id
from common.normalise import AliasResolver, canonical_cve, normalise_key

WS = re.compile(r"\s+")
ELLIPSIS = re.compile(r"\s*(?:\[\s*(?:\.\.\.|…)\s*\]|\.\.\.|…)\s*")   # "...", "…", "[...]"


@dataclass
class Rules:
    version: str
    entity_types: set[str]
    relations: dict[str, list[tuple[set[str], set[str]]]]
    min_confidence: float
    evidence_verbatim: bool
    evidence_case_sensitive: bool
    require_attack_match: set[str]
    max_name_length: int
    evidence_allow_ellipsis: bool = False
    strip_annotations: bool = False
    # entity type -> words; a name made only of these words is a description, not a name
    generic_words: dict[str, set[str]] = field(default_factory=dict)

    @classmethod
    def load(cls, path: str | Path) -> "Rules":
        d = yaml.safe_load(Path(path).read_text())
        relations = {
            rel: [(set(sig["subject"]), set(sig["object"])) for sig in sigs]
            for rel, sigs in d["relations"].items()
        }
        return cls(
            version=str(d["version"]),
            entity_types=set(d["entity_types"]),
            relations=relations,
            min_confidence=float(d.get("min_confidence", 0.0)),
            evidence_verbatim=bool(d.get("evidence", {}).get("verbatim", True)),
            evidence_case_sensitive=bool(d.get("evidence", {}).get("case_sensitive", True)),
            require_attack_match=set(d.get("require_attack_match", [])),
            max_name_length=int(d.get("max_name_length", 100)),
            evidence_allow_ellipsis=bool(d.get("evidence", {}).get("allow_ellipsis", False)),
            strip_annotations=bool(d.get("strip_annotations", False)),
            generic_words={t: {normalise_key(w) for w in ws}
                           for t, ws in (d.get("generic_names") or {}).items()},
        )


@dataclass
class Result:
    facts: list[FactMsg] = field(default_factory=list)
    rejected: list[RejectedMsg] = field(default_factory=list)
    duplicates_in_output: int = 0


class Reject(Exception):
    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason, self.detail = reason, detail


def _ws(s: str) -> str:
    return WS.sub(" ", s).strip()


class Validator:
    def __init__(self, rules: Rules, aliases: AliasResolver):
        self.rules, self.aliases = rules, aliases

    # ------------------------------------------------------------ entities
    def entity(self, raw: object, role: str) -> Entity:
        if not isinstance(raw, dict) or not isinstance(raw.get("type"), str) or not isinstance(raw.get("name"), str):
            raise Reject("schema_violation", f"{role} must be {{type, name}}")
        etype, name = raw["type"].strip(), _ws(raw["name"])
        if etype not in self.rules.entity_types:
            raise Reject("unknown_entity_type", f"{role} type {etype!r}")
        if not name or len(name) > self.rules.max_name_length:
            raise Reject("invalid_name", f"{role} name {name!r}")

        attack_id = None
        if etype == "Vulnerability":
            cve = canonical_cve(name)
            if not cve:
                raise Reject("invalid_cve", f"{role} {name!r} is not a CVE id")
            canonical = cve
        else:
            hit = self.aliases.resolve(etype, name, self.rules.strip_annotations)
            if hit:
                etype, canonical, attack_id = hit["type"], hit["name"], hit["attack_id"]
            elif etype in self.rules.require_attack_match:
                raise Reject("unknown_entity", f"{role} {etype} {name!r} not in ATT&CK")
            elif self.is_generic(etype, name):
                raise Reject("generic_entity", f"{role} {etype} {name!r} is a description, not a name")
            else:
                canonical = name
        return Entity(type=etype, name=canonical, key=f"{etype}|{normalise_key(canonical)}",
                      raw_name=name, attack_id=attack_id)

    def is_generic(self, etype: str, name: str) -> bool:
        words = self.rules.generic_words.get(etype)
        if not words:
            return False
        tokens = re.findall(r"[^\W_]+", normalise_key(name))
        return all(t in words for t in tokens)

    def evidence_found(self, evidence: str, text: str) -> bool:
        ev, text = _ws(evidence), _ws(text)
        if not self.rules.evidence_case_sensitive:
            ev, text = ev.casefold(), text.casefold()
        if ev in text:
            return True
        if not self.rules.evidence_allow_ellipsis:
            return False
        # an elided quote: every fragment verbatim, in order
        pos = 0
        parts = [p for p in ELLIPSIS.split(ev) if p.strip()]
        for part in parts:
            pos = text.find(part.strip(), pos)
            if pos < 0:
                return False
            pos += len(part.strip())
        return len(parts) > 1

    # ------------------------------------------------------------ facts
    def fact(self, raw: object, cand: CandidateMsg) -> FactMsg:
        if not isinstance(raw, dict):
            raise Reject("schema_violation", "fact is not an object")
        rel = raw.get("relation")
        if rel not in self.rules.relations:
            raise Reject("unknown_relation", f"relation {rel!r}")
        subj, obj = self.entity(raw.get("subject"), "subject"), self.entity(raw.get("object"), "object")
        if not any(subj.type in s and obj.type in o for s, o in self.rules.relations[rel]):
            raise Reject("invalid_signature", f"{subj.type} -{rel}-> {obj.type} not allowed")
        if subj.key == obj.key:
            raise Reject("self_loop", f"{subj.key} -{rel}-> itself")

        evidence = raw.get("evidence")
        if not isinstance(evidence, str) or not evidence.strip():
            raise Reject("missing_evidence", "no evidence quote")
        if self.rules.evidence_verbatim and not self.evidence_found(evidence, cand.chunk.text):
            raise Reject("evidence_not_found", f"quote not in chunk: {evidence[:120]!r}")

        conf = raw.get("confidence")
        if not isinstance(conf, (int, float)) or not 0 <= conf <= 1:
            raise Reject("schema_violation", f"confidence {conf!r}")
        if conf < self.rules.min_confidence:
            raise Reject("low_confidence", f"{conf} < {self.rules.min_confidence}")

        c = cand.chunk
        return FactMsg(
            fact_id=fact_id(subj.key, rel, obj.key), subject=subj, relation=rel, object=obj,
            provenance=Provenance(
                report_id=c.report_id, report_hash=c.report_hash, source_url=c.source_url,
                chunk_id=c.chunk_id, model=cand.model, prompt_version=cand.prompt_version,
                extraction_key=cand.extraction_key, confidence=float(conf), evidence=evidence,
                validator_version=self.rules.version,
            ),
        )

    def _reject(self, cand: CandidateMsg, reason: str, detail: str, payload: str) -> RejectedMsg:
        return RejectedMsg(
            reason=reason, detail=detail, report_id=cand.chunk.report_id, chunk_id=cand.chunk.chunk_id,
            extraction_key=cand.extraction_key, model=cand.model, prompt_version=cand.prompt_version,
            validator_version=self.rules.version, payload=payload,
        )

    def validate(self, cand: CandidateMsg) -> Result:
        res = Result()
        try:
            parsed = json.loads(cand.raw_output)
        except json.JSONDecodeError as e:
            res.rejected.append(self._reject(cand, "parse_error", str(e), cand.raw_output))
            return res
        facts: Optional[list] = parsed.get("facts") if isinstance(parsed, dict) else parsed if isinstance(parsed, list) else None
        if not isinstance(facts, list):
            res.rejected.append(self._reject(cand, "schema_violation", "no 'facts' list", cand.raw_output))
            return res

        seen: set[str] = set()
        for raw in facts:
            try:
                fact = self.fact(raw, cand)
            except Reject as r:
                res.rejected.append(self._reject(cand, r.reason, r.detail, json.dumps(raw, ensure_ascii=False)))
                continue
            if fact.fact_id in seen:
                res.duplicates_in_output += 1
                continue
            seen.add(fact.fact_id)
            res.facts.append(fact)
        return res
