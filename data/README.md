# Data

```bash
pip install -r scripts/data/requirements.txt
python scripts/data/download_cisa.py      # report corpus  -> data/corpus/
python scripts/data/download_attack.py    # alias table    -> data/aliases/
```

`make data` runs both. **The corpus (`data/corpus/`, 5 MB) and the alias table
(`data/aliases/`, 1.3 MB) are committed**, so a fresh clone runs without any
download. Only the raw downloads in `data/raw/` (57 MB of HTML pages and the
ATT&CK bundle) are git-ignored. What makes the download repeatable is also
committed:

- `cisa_reports.tsv`: the pinned list of advisories in the corpus, with the
  SHA-256 of each extracted text. The script downloads exactly these pages and
  warns if a text hash differs (CISA revised the page). `--update-list` takes a
  fresh list from the CISA sitemap and rewrites the file.
- the ATT&CK version (`ATTACK_VERSION`) and the SHA-256 of its bundle are pinned
  in `download_attack.py`; a mismatch stops the script.

Files already in `data/raw/` are reused (`--refresh` re-downloads), and
`download_cisa.py --build-only` rebuilds the corpus from them offline.

## `corpus/` – CISA Cybersecurity Advisories

Source: the Cybersecurity Advisories (`AAyy-dddX`) pinned in `cisa_reports.tsv`,
originally all those listed in the [CISA sitemap](https://www.cisa.gov/sitemap.xml)
on 2026-12-23; public U.S. government information. Requests are rate-limited (1.5 s between requests) and checked
against `robots.txt`.

`reports.jsonl`, one report per line:

| field | meaning |
| --- | --- |
| `report_id` | lower-case alert code, e.g. `aa23-025a` (stable id) |
| `alert_code`, `title`, `advisory_type`, `topics` | from the page header |
| `release_date` | derived from the alert code (year + day of year) |
| `last_revised` | "Last Revised" date on the page |
| `source_url` | page that was downloaded |
| `pdf_url`, `stix_url` | CISA's PDF / STIX IOC file for the advisory, if linked |
| `downloaded_at` | UTC time of the download |
| `html_sha256` | hash of the raw HTML |
| `text_sha256` | hash of `text`; use as the *report hash* in idempotency keys |
| `n_chars`, `text` | plain-text article body |

`text` format: blocks separated by a blank line; headings start with `#`,
list items with `- `, table rows are cells joined by ` | `. Inline markup is
removed without adding spaces, so sentences are verbatim (needed for the
evidence check of the validator). Pages with less than 1500 characters of body
text are skipped.

`manifest.json`: download period, script version, counts, skipped pages and
download failures, and a per-report summary without the text.

## `aliases/` – MITRE ATT&CK Enterprise

Source: [mitre-attack/attack-stix-data](https://github.com/mitre-attack/attack-stix-data),
version recorded in the `meta` of both files (with the SHA-256 of the bundle).
Revoked and deprecated objects are left out.

- `attack_entities.json`: threat actors (`intrusion-set`), malware, tools,
  campaigns and techniques with canonical name, ATT&CK id and all aliases
  (the name and the ATT&CK id are included as aliases).
- `alias_index.json`: normalised alias → canonical entity.
  - `by_type[<EntityType>][<key>]`: use this first; the LLM states the entity
    type, which resolves cross-type clashes ("Sofacy" is an alias of the group
    APT28 and of the malware CORESHELL).
  - `any_type[<key>]`: fallback when the type is unknown.
  - `ambiguous_*`: keys that map to more than one entity (mostly sub-techniques
    sharing a name, e.g. "Botnet"); resolve these by ATT&CK id or leave unresolved.

Normalisation key (implement the same in the pipeline): Unicode NFKC,
casefold, runs of whitespace/`-`/`_` replaced by one space, surrounding
punctuation stripped. `"X-Agent"` → `"x agent"`.
