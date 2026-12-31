#!/usr/bin/env python3
"""Download MITRE ATT&CK Enterprise (STIX 2.1) and derive the alias table.

The full STIX bundle (~50 MB) goes to data/raw/attack/ and is not committed.
The derived, small files are written to data/aliases/:

* attack_entities.json  entities with canonical name, ATT&CK id, type and aliases
                        (threat actors, malware, tools, campaigns, techniques)
* alias_index.json      normalised alias -> canonical entity, used by the
                        alias normaliser in the pipeline; aliases that point to
                        more than one entity are listed separately as ambiguous

Normalisation key (must be the same in the pipeline): Unicode NFKC, casefold,
runs of whitespace / '-' / '_' collapsed to one space, surrounding
punctuation stripped. See normalise_key().

The version is pinned (ATTACK_VERSION) and the downloaded bundle is checked
against its SHA-256, so every run produces the same alias table.

Usage:
    python scripts/data/download_attack.py                    # pinned version
    python scripts/data/download_attack.py --version latest   # newest (then update the pin)
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import sys
from collections import defaultdict
from pathlib import Path

import requests

ATTACK_VERSION = "20.1"
ATTACK_SHA256 = "539a843a7b53ed9749740b2123dddae3726b1a4831841c32aca740b011b910b5"
INDEX_URL = "https://raw.githubusercontent.com/mitre-attack/attack-stix-data/master/index.json"
ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = ROOT / "data" / "raw" / "attack"
OUT_DIR = ROOT / "data" / "aliases"

STIX_TYPE_TO_ENTITY = {
    "intrusion-set": "ThreatActor",
    "malware": "Malware",
    "tool": "Tool",
    "campaign": "Campaign",
    "attack-pattern": "Technique",
}


sys.path.insert(0, str(ROOT / "services"))
from common.normalise import normalise_key  # noqa: E402  (same rule as the pipeline's alias normaliser)


def resolve_version(version: str | None) -> tuple[str, str]:
    index = requests.get(INDEX_URL, timeout=30).json()
    coll = next(c for c in index["collections"] if c["name"] == "Enterprise ATT&CK")
    versions = coll["versions"]
    if version == "latest":
        v = versions[0]
    else:
        v = next((x for x in versions if x["version"] == version), None)
        if v is None:
            raise SystemExit(f"unknown version {version}; available: {[x['version'] for x in versions[:10]]} ...")
    return v["version"], v["url"]


def download(url: str, path: Path) -> None:
    if path.exists():
        print(f"using cached {path.relative_to(ROOT)}")
        return
    print(f"downloading {url}")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".part")
    with requests.get(url, stream=True, timeout=60) as r:
        r.raise_for_status()
        with tmp.open("wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    tmp.rename(path)


def extract_entities(bundle: dict) -> list[dict]:
    entities = []
    for obj in bundle["objects"]:
        etype = STIX_TYPE_TO_ENTITY.get(obj.get("type"))
        if not etype or obj.get("revoked") or obj.get("x_mitre_deprecated"):
            continue
        ext = next((r for r in obj.get("external_references", []) if r.get("source_name") == "mitre-attack"), {})
        attack_id = ext.get("external_id")
        aliases = obj.get("aliases", []) + obj.get("x_mitre_aliases", [])
        # keep order, drop duplicates; name and ATT&CK id are aliases too
        seen, alias_list = set(), []
        for a in [obj["name"], *aliases, *( [attack_id] if attack_id else [] )]:
            if a and a not in seen:
                seen.add(a)
                alias_list.append(a)
        entities.append({
            "type": etype,
            "name": obj["name"],
            "attack_id": attack_id,
            "stix_id": obj["id"],
            "aliases": alias_list,
            "url": ext.get("url"),
        })
    entities.sort(key=lambda e: (e["type"], e["name"].casefold()))
    return entities


def _split(targets: dict[str, dict[str, dict]]) -> tuple[dict, dict]:
    index, ambiguous = {}, {}
    for key, tgt in sorted(targets.items()):
        if len(tgt) == 1:
            index[key] = next(iter(tgt.values()))
        else:
            ambiguous[key] = sorted(tgt.values(), key=lambda t: (t["type"], t["name"]))
    return index, ambiguous


def build_index(entities: list[dict]) -> dict:
    """Two lookups: per entity type (the LLM states the type, so "Sofacy" as a
    ThreatActor resolves to APT28 even though CORESHELL malware has the same
    alias), and type-agnostic as a fallback."""
    any_type: dict[str, dict[str, dict]] = defaultdict(dict)
    by_type: dict[str, dict[str, dict[str, dict]]] = defaultdict(lambda: defaultdict(dict))
    for e in entities:
        ref = {"type": e["type"], "name": e["name"], "attack_id": e["attack_id"]}
        for a in e["aliases"]:
            any_type[normalise_key(a)][e["stix_id"]] = ref
            by_type[e["type"]][normalise_key(a)][e["stix_id"]] = ref
    result = {"by_type": {}, "ambiguous_by_type": {}}
    for etype in sorted(by_type):
        idx, amb = _split(by_type[etype])
        result["by_type"][etype] = idx
        if amb:
            result["ambiguous_by_type"][etype] = amb
    result["any_type"], result["ambiguous_any_type"] = _split(any_type)
    return result


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--version", default=ATTACK_VERSION,
                    help=f"ATT&CK version, e.g. 20.1, or 'latest' (default: pinned {ATTACK_VERSION})")
    args = ap.parse_args()

    version, url = resolve_version(args.version)
    path = RAW_DIR / f"enterprise-attack-{version}.json"
    download(url, path)
    raw = path.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    if version == ATTACK_VERSION and sha != ATTACK_SHA256:
        raise SystemExit(f"SHA-256 mismatch for ATT&CK {version}: {sha} != pinned {ATTACK_SHA256}; delete {path} and retry")
    if version != ATTACK_VERSION:
        print(f"NOTE: not the pinned version; to pin it set ATTACK_VERSION = {version!r}, ATTACK_SHA256 = {sha!r}")
    bundle = json.loads(raw)

    entities = extract_entities(bundle)
    index = build_index(entities)
    meta = {
        "source": "MITRE ATT&CK Enterprise (STIX 2.1)",
        "version": version,
        "url": url,
        "sha256": hashlib.sha256(raw).hexdigest(),
        "built_at": dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(),
        "license": "https://attack.mitre.org/resources/legal-and-branding/terms-of-use/",
        "normalisation": "NFKC, casefold, [whitespace-_]+ -> ' ', strip punctuation",
    }
    counts: dict[str, int] = defaultdict(int)
    for e in entities:
        counts[e["type"]] += 1

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "attack_entities.json").write_text(json.dumps(
        {"meta": {**meta, "counts": dict(counts)}, "entities": entities}, indent=1, ensure_ascii=False))
    (OUT_DIR / "alias_index.json").write_text(json.dumps(
        {"meta": meta, **index}, indent=1, ensure_ascii=False))
    n_amb = sum(len(v) for v in index["ambiguous_by_type"].values())
    print(f"ATT&CK {version}: {dict(counts)}; {len(index['any_type'])} type-agnostic aliases, "
          f"{n_amb} ambiguous within a type -> {OUT_DIR.relative_to(ROOT)}/")


if __name__ == "__main__":
    main()
