# Data

Run `make rpki-data` from the repository root to fetch and verify the 14 RPKI archives used by the final replay.

- Dates: 1–14 September 2026
- Source: `ripencc.tal`
- Checks: SHA-256 against `workloads/results/sources/rpki.json`
- Local cache: ignored `.cache/phase13/`

The repository stores only aggregate results and a synthetic example in `sample/chunks.csv`. The underlying archives remain subject to RIPE NCC terms.

## Other datasets

| Dataset | Code | Evidence |
| --- | --- | --- |
| TerraDS | `src/analytics/terrads.py` | `workloads/results/terrads/` |
| RIPE RIS | `src/analytics/ris.py` | `workloads/results/sources/bgp.json` |
| OpenINTEL | `src/analytics/dns.py` | `workloads/results/sources/dns.json` |

Only RPKI uses the live K3s replay. The other datasets use recorded receipts and tests.
