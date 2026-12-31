"""Entity name normalisation and alias resolution (MITRE ATT&CK alias table).

normalise_key() is also used by scripts/data/download_attack.py to build the
alias index, so lookups and index use exactly the same rule."""
from __future__ import annotations

import json
import re
import unicodedata
from pathlib import Path
from typing import Optional

CVE_RE = re.compile(r"^CVE\s*-\s*(\d{4})\s*-\s*(\d{4,})$", re.I)
ANNOTATION_RE = re.compile(r"\s*[\[(].*$")                        # "Name [T1033]" / "Name (APT38)"
BRACKETED_RE = re.compile(r"[\[(]\s*([^\[\]()]+?)\s*[\])]?\s*$")
ATTACK_ID_RE = re.compile(r"\b([TGSC]\d{4}(?:\.\d{3})?)\b", re.I)  # T1033, T1566.001, G0007, S0002, C0024


def normalise_key(name: str) -> str:
    s = unicodedata.normalize("NFKC", name).casefold()
    s = re.sub(r"[\s\-_]+", " ", s)
    return s.strip(" .,;:\"'()[]")


def canonical_cve(name: str) -> Optional[str]:
    """'cve -2025-0282' -> 'CVE-2025-0282'; None if it is not a CVE id."""
    m = CVE_RE.match(name.strip())
    return f"CVE-{m.group(1)}-{m.group(2)}" if m else None


class AliasResolver:
    def __init__(self, path: str | Path):
        data = json.loads(Path(path).read_text())
        self.version = data["meta"]["version"]
        self.by_type: dict[str, dict] = data["by_type"]
        self.any_type: dict = data["any_type"]

    def resolve(self, etype: str, name: str, strip_annotations: bool = False) -> Optional[dict]:
        """Return {"type", "name", "attack_id"} of the ATT&CK entity or None.

        Lookup by the stated type first. The type-agnostic fallback is used only
        within a family of compatible types (the LLM often confuses Malware and Tool).

        strip_annotations: also try the name without a bracketed suffix
        ("System Owner/User Discovery [T1033]") and any ATT&CK id inside it."""
        for key in self._candidates(name, strip_annotations):
            hit = self.by_type.get(etype, {}).get(key)
            if hit:
                return hit
            hit = self.any_type.get(key)
            if hit and {etype, hit["type"]} <= {"Malware", "Tool"}:
                return hit
        return None

    @staticmethod
    def _candidates(name: str, strip_annotations: bool) -> list[str]:
        keys = [normalise_key(name)]
        if strip_annotations:
            bare = normalise_key(ANNOTATION_RE.sub("", name))
            if bare:
                keys.append(bare)
            keys += [normalise_key(m) for m in BRACKETED_RE.findall(name)]   # "... (APT38)" -> "apt38"
            keys += [m.casefold() for m in ATTACK_ID_RE.findall(name)]
        return keys
