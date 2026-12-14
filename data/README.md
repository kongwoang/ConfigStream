# Reproduce the RPKI replay

Run `make rpki-data` from the repository root. It verifies SHA-256 for 14 XZ archives
(1–14 September 2026, **ripencc.tal**) against the [pinned inventory](../workloads/results/dataset-feasibility/rpki.json).
Missing files are fetched into the ignored `.cache/phase13/` folder. The loader stops on a changed archive.

RIPE NCC publishes the [repository archive](https://github.com/RIPE-NCC/internet-dataset-descriptions/blob/main/rpki-repo-archive.md).
Use the publisher's terms for the underlying data. No rights to redistribute those files are granted by this repository.
Only aggregate measurements and a **synthetic** [example](sample/chunks.csv) are included here.

Each Kafka key is a day and chunk number. The value contains up to 1,000 lines of
`ASN,prefix,max_length`. The example expands each message into columns for readability.
Offsets 0 and 1 are a retry. The first authorization returns on day 3, so its mask is 5
(binary 101). A gap means absence in the observed set only.

The [SQLite reference](../workloads/results/milestone/rpki-oracle.json) projects daily membership
and adjacent additions/removals from the independent Phase 17 oracle on the dev branch.
Day 1 has no predecessor. The mart is compared with this reference only after SQL execution.

### Check the actual identities in Gold

After a successful replay on the prepared K3s machine, use the run ID printed by the producer task.
The development branch includes a read-only check of every permission in the retained Gold files.

```sh
PYTHONPATH=infra/k8s/scripts:. .venv/bin/python -m infra.lakehouse.audit_rpki "$RUN_ID"
```

The [four recorded replays](../workloads/results/milestone/rpki-identities.json) matched all
14 [daily set digests](../workloads/results/phase17/oracle-daily-states.json) and all
13 [transition digests](../workloads/results/phase17/oracle-transitions.json).
This extra check runs separately from the dashboard gate. The gate checks the daily counts.
The audit also detects substitutions that leave those counts unchanged.
