"""The fixed extraction prompt. Changing anything here requires a new
PROMPT_VERSION (it is part of the extraction key and of the provenance)."""
from __future__ import annotations

import hashlib
import json

PROMPT_VERSION = "v1"

SYSTEM_PROMPT = """You extract cyber threat intelligence facts from report text.
Return ONLY a JSON object of the form {"facts": [...]}; each fact is
{"subject": {"type": T, "name": N}, "relation": R, "object": {"type": T, "name": N},
 "evidence": E, "confidence": C}

Entity types T: ThreatActor, Malware, Tool, Vulnerability, Technique, Campaign.
Relations R and allowed (subject type -> object type):
- USES: ThreatActor|Campaign -> Malware|Tool|Technique; Malware|Tool -> Technique
- EXPLOITS: ThreatActor|Campaign|Malware -> Vulnerability
- ATTRIBUTED_TO: Campaign|Malware -> ThreatActor
- ALIAS_OF: ThreatActor -> ThreatActor; Malware -> Malware

Rules:
- E is a short quote copied EXACTLY, character for character, from the text that states the fact.
- C is your confidence between 0 and 1.
- Vulnerabilities are named by their CVE id (e.g. CVE-2023-23397).
- Techniques are named by their MITRE ATT&CK name or id (e.g. T1566.001) if the text gives one.
- Extract only facts stated in the text. If there are none, return {"facts": []}."""


def build_messages(chunk_text: str) -> list[dict]:
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": f"Report text:\n\n{chunk_text}"},
    ]


def request_hash(messages: list[dict]) -> str:
    """Key under which the mock LLM finds the recorded response for a request."""
    return hashlib.sha256(json.dumps(messages, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
