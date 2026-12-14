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

## Other datasets

| Dataset | Code in this branch | Input |
| --- | --- | --- |
| TerraDS | [GraphFrames and MLlib](../src/analytics/terrads.py) | [Repository and version ledgers](../workloads/results/terrads/) |
| [RIPE RIS](../workloads/results/dataset-feasibility/bgp.json) | [Reconcile retries with a sorted reference](../src/analytics/ris.py) | [Synthetic test](../tests/spark/test_ris_reconciliation.py) and [recorded recovery](../workloads/results/phase18-finalization/) |
| [OpenINTEL](../workloads/results/dataset-feasibility/dns.json) | [Compare observed DNS address sets](../src/analytics/dns.py) | [Synthetic test](../tests/spark/test_dns_history.py) and [recorded results](../workloads/results/phase19/acceptance.json) |

Only RPKI uses the live K3s replay. For the original data preparation and full offline runs,
see [workloads](https://github.com/kongwoang/ConfigStream/tree/dev/workloads)
and [benchmarks](https://github.com/kongwoang/ConfigStream/tree/dev/benchmarks) on `dev`.
