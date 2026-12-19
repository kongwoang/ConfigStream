# Recorded evidence

This directory is the committed evidence bundle for the final branch. The folders use short content names so a reader can find a record without knowing an internal milestone number.

| Directory | Purpose | Current entry point |
| --- | --- | --- |
| `sources/` | Pinned source inventories and source-level measurements | `bgp.json`, `dns.json`, `rpki.json` |
| `terrads/` | TerraDS ground truth and replay validation | `replay-validation.json`, `ground-truth-summary.json` |
| `demo/` | Demo runs, validation receipts and recorded measurements | `rpki-k3s.json`, `rpki-representations.json`, `airflow-trino.json` |
| `policies/` | Cluster execution and closure policies | `k8s/execution-policy.json`, `k8s/closure-policy-amendment.json` |

The report and dashboard link to these records. The `demo/` folder contains the retained RPKI, DNS and RIS receipts together with the December 2026 demonstration measurements. Private course checks, generated logs and duplicate exports stay outside the committed bundle. Add a new record to the smallest content folder that explains what it contains.

All committed JSON records use lowercase kebab-case filenames.
