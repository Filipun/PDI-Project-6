import json
from pathlib import Path

import pytest

from common.chunking import chunk_text
from common.messages import CandidateMsg, ChunkMsg
from common.normalise import AliasResolver, canonical_cve, normalise_key
from validator.logic import Rules, Validator

ROOT = Path(__file__).resolve().parents[1]
TEXT = "APT28 used the X-Agent implant to exfiltrate data via CVE-2023-23397 in Microsoft Outlook."


@pytest.fixture(scope="module")
def validator():
    return Validator(Rules.load(ROOT / "config/validator-rules.yaml"),
                     AliasResolver(ROOT / "data/aliases/alias_index.json"))


def cand(facts, text=TEXT) -> CandidateMsg:
    chunk = ChunkMsg(report_id="r1", report_hash="h", chunk_id=0, n_chunks=1, text=text)
    raw = facts if isinstance(facts, str) else json.dumps({"facts": facts})
    return CandidateMsg(chunk=chunk, model="m", prompt_version="v1", extraction_key="k", raw_output=raw, from_store=False)


def fact(s, rel, o, evidence, conf=0.9):
    return {"subject": {"type": s[0], "name": s[1]}, "relation": rel,
            "object": {"type": o[0], "name": o[1]}, "evidence": evidence, "confidence": conf}


def test_readme_example(validator):
    res = validator.validate(cand([
        fact(("ThreatActor", "APT28"), "USES", ("Malware", "X-Agent"), "APT28 used the X-Agent implant"),
        fact(("ThreatActor", "APT28"), "EXPLOITS", ("Vulnerability", "CVE-2023-23397"), "via CVE-2023-23397 in Microsoft Outlook"),
    ]))
    assert not res.rejected
    uses, exploits = res.facts
    assert uses.object.name == "CHOPSTICK" and uses.object.raw_name == "X-Agent"   # alias resolved
    assert exploits.object.key == "Vulnerability|cve 2023 23397"


def test_aliases_give_same_fact_id(validator):
    a = validator.validate(cand([fact(("ThreatActor", "Fancy Bear"), "USES", ("Malware", "X-Agent"), "used the X-Agent")]))
    b = validator.validate(cand([fact(("ThreatActor", "APT28"), "USES", ("Malware", "CHOPSTICK"), "used the X-Agent")]))
    assert a.facts[0].fact_id == b.facts[0].fact_id


@pytest.mark.parametrize("bad, reason", [
    (fact(("ThreatActor", "APT28"), "USES", ("Malware", "X-Agent"), "APT28 deployed X-Agent"), "evidence_not_found"),
    (fact(("ThreatActor", "APT28"), "HATES", ("Malware", "X-Agent"), "APT28"), "unknown_relation"),
    (fact(("Vulnerability", "CVE-2023-23397"), "USES", ("Malware", "X-Agent"), "APT28"), "invalid_signature"),
    (fact(("ThreatActor", "APT28"), "EXPLOITS", ("Vulnerability", "Outlook bug"), "APT28"), "invalid_cve"),
    (fact(("Country", "Russia"), "USES", ("Malware", "X-Agent"), "APT28"), "unknown_entity_type"),
    (fact(("ThreatActor", "APT28"), "USES", ("Malware", "X-Agent"), "APT28", conf=1.5), "schema_violation"),
])
def test_rejections(validator, bad, reason):
    res = validator.validate(cand([bad]))
    assert not res.facts and res.rejected[0].reason == reason


def test_parse_error(validator):
    res = validator.validate(cand("not json"))
    assert res.rejected[0].reason == "parse_error"


def test_duplicate_within_output(validator):
    f = fact(("ThreatActor", "APT28"), "USES", ("Malware", "X-Agent"), "APT28 used the X-Agent implant")
    res = validator.validate(cand([f, f]))
    assert len(res.facts) == 1 and res.duplicates_in_output == 1


def test_normalisation():
    assert normalise_key("  X-Agent ") == "x agent"
    assert canonical_cve("cve -2025-0282") == "CVE-2025-0282"
    assert canonical_cve("Outlook") is None


def test_chunking_deterministic_and_bounded():
    reports = [json.loads(l) for l, _ in zip(open(ROOT / "data/corpus/reports.jsonl"), range(5))]
    for r in reports:
        a, b = chunk_text(r["text"], 2000), chunk_text(r["text"], 2000)
        assert a == b and all(len(c) <= 2000 for c in a)


# ---------------------------------------------------------------- rules v2
@pytest.fixture(scope="module")
def validator_v1():
    return Validator(Rules.load(ROOT / "config/validator-rules.v1.yaml"),
                     AliasResolver(ROOT / "data/aliases/alias_index.json"))


GENERIC_TEXT = "The threat actor used Mimikatz. Chinese MSS-affiliated actors exploited CVE-2019-19781 and deployed ransomware."


@pytest.mark.parametrize("name", ["threat actor", "Chinese MSS-affiliated actors", "unknown malicious cyber actor", "North Korea"])
def test_generic_actor_rejected_in_v2_only(validator, validator_v1, name):
    f = fact(("ThreatActor", name), "USES", ("Tool", "Mimikatz"), "used Mimikatz")
    assert validator.validate(cand([f], GENERIC_TEXT)).rejected[0].reason == "generic_entity"
    assert validator_v1.validate(cand([f], GENERIC_TEXT)).facts


@pytest.mark.parametrize("name", ["Ryuk actors", "Kimsuky", "Lazarus Group"])
def test_named_actor_kept(validator, name):
    res = validator.validate(cand([fact(("ThreatActor", name), "USES", ("Tool", "Mimikatz"), "used Mimikatz")], GENERIC_TEXT))
    assert res.facts and not res.rejected


def test_generic_malware_rejected(validator):
    res = validator.validate(cand([fact(("ThreatActor", "APT28"), "USES", ("Malware", "ransomware"), "deployed ransomware")], GENERIC_TEXT))
    assert res.rejected[0].reason == "generic_entity"


def test_annotated_names_resolve_in_v2(validator, validator_v1):
    text = "They ran whoami (System Owner/User Discovery [T1033]). Advanced Persistent Threat 38 (APT38) did it."
    f = fact(("ThreatActor", "Advanced Persistent Threat 38 (APT38)"), "USES",
             ("Technique", "System Owner/User Discovery [T1033"), "They ran whoami")
    res = validator.validate(cand([f], text))
    assert res.facts[0].subject.name == "APT38" and res.facts[0].object.attack_id == "T1033"
    assert validator_v1.validate(cand([f], text)).rejected[0].reason == "unknown_entity"


@pytest.mark.parametrize("evidence, ok", [
    ("APT28 used the X-Agent ... via CVE-2023-23397", True),
    ("APT28 used the X-Agent … in Microsoft Outlook", True),
    ("APT28 used [...] CVE-2023-23397", True),
    ("via CVE-2023-23397 ... APT28 used", False),      # fragments out of order
    ("APT28 used ... X-Agent deployed", False),        # a fragment not in the text
])
def test_elided_evidence(validator, validator_v1, evidence, ok):
    f = fact(("ThreatActor", "APT28"), "USES", ("Malware", "X-Agent"), evidence)
    assert bool(validator.validate(cand([f])).facts) is ok
    assert validator_v1.validate(cand([f])).rejected[0].reason == "evidence_not_found"
