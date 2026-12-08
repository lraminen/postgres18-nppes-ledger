# PostgreSQL 18 benchmarks for Virginia and VA, MD, DC

Both databases replayed the CMS November 2026 NPPES V.2 full replacement effective November 2, 2026, followed by the weekly archives ending November 8, 15, and 22. Each database then used the June 30, 2026 bulk release of 2025 CMS General Payments for its own recipient-state scope. The bulk CSV SHA-256 was `33f1b5f1f55804d3b4215f297dc84862ab0e85568940adbd248e085f3afc0ae1`. The runner's JSON records the source URL and SHA-256 from each batch receipt. [NPPES inputs](../ingestion/README.md) · [Open Payments release](../ingestion/open-payments.md)

The runs used PostgreSQL 18.7 on the pinned Bookworm image with Docker 29.9.2, Compose 2.40.3, Python 3.12.14, and a Linux x86-64 Codex Cloud instance. The instance used an Intel Xeon Platinum 8573C with a four-vCPU quota and a 16 GiB memory limit. These measurements describe this instance and workload. [Reproduction commands](README.md)

| NPPES archive effective date | ZIP SHA-256 |
| --- | --- |
| 2026-11-02 | `c5a34fba9b2e04bcb87358a1e3f9f4bbfc79b49b71fb37b71f9de43570c18713` |
| 2026-11-08 | `080d7707861576c58d769796c5991904c7bd8a183c2cb7db76159c9a98ca1e5a` |
| 2026-11-15 | `cfdac80d3056c24428d8a96dc4b02c5a3cda336c44ea6016e416657cb2e35054` |
| 2026-11-22 | `d0e73f9d00ee816d1053d9c1005bd429183b13fce3ebf55bc2fde382274d2897` |

## End-to-end NPPES loads

Wall time covers the loader process from startup through commit, including validation, staging, and reconciliation. The source ZIPs were already local. The Open Payments download overlapped part of the NPPES replay on the same instance. Peak RSS is for the Python loader, in MiB.

| Archive effective date | VA staged | VA seconds | VA peak RSS | VA, MD, DC staged | VA, MD, DC seconds | VA, MD, DC peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Nov 2, full replacement | 203,234 | 200.28 | 242.2 | 475,388 | 481.97 | 302.1 |
| Nov 8, weekly | 808 | 4.27 | 178.1 | 1,974 | 9.16 | 233.5 |
| Nov 15, weekly | 654 | 3.27 | 173.0 | 1,533 | 7.86 | 226.3 |
| Nov 22, weekly | 673 | 2.97 | 173.7 | 1,562 | 6.87 | 229.1 |

## 2025 General Payments reconciliation

The CMS datastore reported 397,902 records for VA, 315,851 for MD, and 48,023 for DC. The scoped CSV stage counts matched those totals. Payment loader wall time includes the full national CSV scan, normalization, COPY, classification, temporal foreign-key validation, and commit. [CMS General Payments release](https://openpaymentsdata.cms.gov/dataset/fb0b1734-1410-429d-92f6-3f4b35218e5e)

| Scope | Staged | Accepted | Quarantined | Duplicate skips | Wall seconds | Python peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| VA | 397,902 | 376,956 | 20,946 | 0 | 228.59 | 30.0 |
| VA, MD, DC | 761,776 | 727,716 | 34,060 | 0 | 338.19 | 30.1 |

The full attribution report returned one row for every accepted record in both scopes. The corridor mobility report observed 68 changes between VA, MD, and DC, including 21 moves from MD to VA and eight from VA to MD. The Virginia-only ledger recorded eight VA-to-MD scope exits.

## Streaming and PostgreSQL plans

The benchmark reran the monthly ZIP's staging step after ingestion and analytics validation. It measured one staging pass per scope. Planner workloads used one warm-up and three recorded executions per case on the same running service. Index construction and warm-up are outside the reported execution medians. PostgreSQL used 128 MB `shared_buffers`, 8 MB `temp_buffers`, 4 GB `effective_cache_size`, 8 KiB blocks, `random_page_cost=4`, and `hash_mem_multiplier=2`. The runner disabled JIT and parallel query. It used 4 MB `work_mem` except for the second full-absence case at 64 MB. I/O timing was off. [Workload definitions and reproduction commands](README.md)

| Scope | Baseline staging seconds | Staged providers per second | Python staging peak RSS (MiB) |
| --- | ---: | ---: | ---: |
| VA | 61.77 | 3,290 | 235.5 |
| VA, MD, DC | 79.52 | 5,978 | 304.6 |

| Workload | VA median (ms) | VA, MD, DC median (ms) |
| --- | ---: | ---: |
| Full-year range containment | 282.62 | 564.97 |
| Full-year explicit date bounds | 345.67 | 469.92 |
| 500-payment range containment | 37.80 | 25.04 |
| 500-payment explicit date bounds | 4.08 | 56.07 |
| Weekly active lookup with partial B-tree | 1.88 | 3.09 |
| Weekly active lookup without partial B-tree | 27.97 | 50.91 |
| Full-snapshot absence MERGE, 4 MB | 455.26 | 1,165.07 |
| Full-snapshot absence MERGE, 64 MB | 352.89 | 773.87 |

**Full-year attribution.** Both date predicates matched 376,956 VA facts totaling $86,609,437.86 against 204,609 provider versions. They matched 727,716 corridor facts totaling $179,124,955.96 against 479,054 versions. PostgreSQL used sequential scans and an NPI hash join with the date predicate as a join filter in all four cases. The hashes used two batches in VA and four in the corridor. Median-run temporary writes were 1,454 blocks for the range predicate and 1,441 for bounds in VA, and 4,612 for ranges and 4,567 for bounds in the corridor.

**Selective attribution.** Range containment used nested loops and 500 GiST index-only probes in each scope. Explicit bounds used B-tree probes in VA. In the corridor, PostgreSQL hashed the 500 payment rows and scanned the bounds projection. That plan read 3,071 local blocks in its median run.

**Weekly active lookup.** The lookup probed 434 audited NPIs in VA and 1,062 in the corridor. Both plans used the partial B-tree when it was available and switched to probes on the temporal GiST key after its removal.

**Full-snapshot absence.** PostgreSQL used a left hash join at both memory settings and updated 822 VA rows and 2,181 corridor rows. At 4 MB, the hash used four batches and wrote 2,184 temporary blocks in VA, and eight batches and 5,963 blocks in the corridor. At 64 MB, both hashes used one batch and recorded zero temporary spill blocks. The measurements cover the absence branch and the session-local data projections described in the workload definitions. Timing can vary with Cloud scheduling and PostgreSQL cache state.
