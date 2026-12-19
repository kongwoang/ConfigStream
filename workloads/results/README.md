# Recorded evidence

This directory is the committed evidence bundle for the final branch. Each record is a small, named receipt that supports the report, demo or a reproducibility check.

| Directory | Purpose | Current entry point |
| --- | --- | --- |
| dataset-feasibility/ | Pinned source inventories and source-level measurements | bgp.json, dns.json, rpki.json |
| milestone/ | Final demo runs and measurements used by the report | rpki-k3s.json, rpki-oracle.json, rpki-cluster.json, rpki-load.json, rpki-scale.json, rpki-plans.json |
| terrads/ | Terraform ground truth and replay validation | replay-validation.json, ground-truth-summary.json |
| phase17-closure/ | Retained RPKI acceptance receipt | acceptance.json |
| phase18-finalization/ | Retained RIS history and failure analysis | full-hour-validation.json, root-cause-analysis.json |
| phase19/ | DNS validation receipt | acceptance.json |
| phase20/ | RPKI representation and query measurements | rpki-representations.json |
| phase20-k8s/ | Cluster execution policies | execution-policy.json, closure-policy-amendment.json |

The report and dashboard link to the records above. milestone/ is the canonical set for the current December 2026 demo. The phase directories retain older acceptance and policy receipts so their provenance remains visible. New measurements should add one record to the smallest applicable directory and update this index.

All committed JSON records use lowercase kebab-case filenames. Generated logs, private course checks and duplicate exports stay outside the committed evidence bundle.
