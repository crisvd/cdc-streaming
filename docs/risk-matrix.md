# Risk matrix

Likelihood / impact are my judgement for a deployment of this design on a real database. "Status" says what the repository does about it.

| ID | Risk | L | I | Mitigation in this repo | Status |
|---|---|---|---|---|---|
| R1 | **Unconsumed slot fills the source's disk** and takes production down | M | H | `status` shows retained WAL; runbook; evaluation reproduces a lost slot; `max_slot_wal_keep_size` documented | Open: no alerting, no automatic slot drop |
| R2 | **Advancing the slot before the sink commits** loses data on a crash | L | H | Order fixed in the loop; crashes injected at both points; replica still equals source | Mitigated |
| R3 | **Replica diverges silently** (bug, manual write, lost slot) | M | H | `verify` diffs rows; fail-closed apply; `resync` | Mitigated; verification is on demand, not scheduled |
| R4 | **`test_decoding` is not a stable format** | M | M | Parser has its own tests; contract independent of the plugin | Open: `pgoutput` not implemented |
| R5 | **Unsupported schema change** (drop, rename, type change) breaks or silently diverges | M | M | Additive only; anything else fails closed | Documented |
| R6 | **Single consumer is a bottleneck and a single point of failure** (48 changes/s measured here) | H | M | Stated; not parallelised | Open |
| R7 | **TOASTed columns omitted in an UPDATE** for a row the replica never saw | L | M | Detected, rolls back, asks for `resync` | Mitigated |
| R8 | **Snapshot/slot ordering mistake** creates a gap | L | H | Slot first, then REPEATABLE READ copy; overlap replayed idempotently; tested | Mitigated |
| R9 | **Evaluation reads as a CDC benchmark or as proof for the aggregate's -17.9%** | M | L | README states both are properties of this workload | Documented |
| R10 | **`lag_bytes` overstates what is left to deliver** (it counts catalog-only WAL, e.g. auto-ANALYZE, that is never decoded; found as a flaky test) | M | L | Test asserts the real property (nothing decodable pending; `confirmed_flush_lsn` reached the last decoded commit); a deterministic test provokes the cause; README says it. Do not alert on `lag_bytes == 0` | `test_lag_counts_wal_the_consumer_will_never_receive`, `pg_waldump` of one occurrence | Documented |
| R11 | **Personal data in a replica**: a real CDC copy duplicates PII to another store | M | H | Synthetic data only | Open: retention, masking and access control for a real replica |
| R12 | **Replica is writable**: a manual write makes it diverge | L | M | Read-only by convention; `verify` reports `extra`/`different` | Documented |
