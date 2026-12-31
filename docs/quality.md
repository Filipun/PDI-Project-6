# Error analysis of the recorded LLM output

> **Final numbers** (101 recorded reports, 1,359 chunks, hand-labelled
> precision) are in the technical report (`docs/report/report.pdf`, §7.2) and in
> `experiments/results/quality/`: 2,135 proposed facts, v1 accepts 1,693, v2
> 1,091; precision on 121 labelled facts raw 35.5 %, v1 38.1 %, v2 88.9 %.
> A full Docker ingestion gives exactly the same 1,091 accepted facts and DLQ
> reasons (same validator code). The analysis below was done earlier on the
> first 46 reports and motivated rules v2; its counts are from that subset.

Input: the responses of `gemini-3.5-flash-lite` (prompt `v1`) for the 46 fully
recorded reports (514 chunks) available at the time.

## What the model gets wrong

| Error | Example | Caught by |
| --- | --- | --- |
| Description used as a name | `threat actor` (86×), `cyber actors`, `Chinese MSS-affiliated actors`, `North Korean government`, `ransomware` | v2: `generic_entity` |
| Category used as an alias | `Mimikatz ALIAS_OF Credential Stealer`, `JBiFrost ALIAS_OF Remote Access Trojan` | partly: Tool–Tool `invalid_signature`; Malware–Malware passes v1, v2 rejects the generic object |
| Alias of itself after normalisation | `Dridex ALIAS_OF Bugat` (both are Dridex in ATT&CK) | `self_loop` |
| ATT&CK tactic instead of a technique | `Lateral Movement`, `Privilege Escalation`, retired ids (`T1192`) | `unknown_entity` |
| Annotated names | `System Owner/User Discovery [T1033`, `Advanced Persistent Threat 38 (APT38)` | v1 rejects (`unknown_entity`); v2 resolves them |
| Elided quote | `... cash-out scheme... HOPLIGHT` | v1 `evidence_not_found`; v2 accepts if every fragment is verbatim, in order |
| Non-CVE as Vulnerability | `coronavirus-themed phishing lures`, `TMUI RCE vulnerability` | `invalid_cve` |
| Broken JSON | 3 of 514 outputs | `parse_error` |
| Confidence | almost always 0.8–1.0, no signal | – (min_confidence stays 0) |

## Rule sets

| | v1 (`validator-rules.v1.yaml`) | v2 (`validator-rules.yaml`) |
| --- | --- | --- |
| proposed facts | 728 | 728 |
| accepted | 563 (77 %) | 340 (47 %) |
| distinct facts | 505 | 304 |
| main rejection | `unknown_entity` 68 | `generic_entity` 277 |

v2 is stricter on names and more lenient on formatting:

- **generic_names** rejects a ThreatActor/Malware/Tool that is not in ATT&CK
  and consists only of descriptive words. A name with any other word stays
  (`Ryuk actors`, `SamSam actors`). Checked by hand: none of the 277 rejected
  names is a real name.
- **strip_annotations** and **allow_ellipsis** recover facts v1 rejected for
  formatting only.

## Trade-off: precision against recall

Without the generic filter, `threat actor` becomes the second biggest node in
the graph (82 facts) and links unrelated reports: two facts "threat actor
USES PowerShell" from different reports are merged although they are about
different actors. That is wrong, so v2 removes them.

The cost: every `ThreatActor EXPLOITS Vulnerability` fact (50 in v1) had a
generic subject, so v2 keeps no such fact; CVEs remain only through
`Malware EXPLOITS Vulnerability` (19). An alternative that keeps them would be
a per-report placeholder actor ("unattributed actor of report X"); not
implemented.

Precision per stage (raw LLM output, v1, v2) comes from the hand-labelled
sample `eval/labels.csv`; see `eval/README.md`.
