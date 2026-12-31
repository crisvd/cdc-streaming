# cdc-streaming

**Change data capture from a real Postgres (logical decoding) into a DuckDB replica and a streaming aggregate, built to survive a consumer that keeps dying** — with delivery guarantees stated and measured, not assumed.

> Spanish summary: [README.es.md](README.es.md). Numbers: [reports/evaluation.md](reports/evaluation.md). Decisions: [docs/DECISIONS.md](docs/DECISIONS.md). Operations: [docs/RUNBOOK.md](docs/RUNBOOK.md).

## What it does

```text
 Postgres 16 (wal_level=logical)           consumer (Python)                         DuckDB replica
 customers, orders  ─► replication slot ─► peek ─► parse (test_decoding) ─► apply ONE source transaction in ONE sink transaction:
                       (cdc_slot)                                             replica rows + windowed aggregate + checkpoint LSN
                                              ▲                                              │
                                              └──────────── confirm the slot ONLY after the sink committed ◄┘
```

* **Peek, apply, then advance.** The slot is confirmed after the sink committed, never before. A crash in between redelivers: delivery is **at-least-once**. The sink stores the last applied commit LSN *in the same transaction* as the data, so a redelivered transaction is skipped: the **effect** is exactly-once. Advancing first would turn a crash into silent data loss.
* **One source transaction = one sink transaction.** A reader of the replica never sees half of one; a consumer that dies mid-transaction leaves nothing behind. Rolled-back source transactions never reach the sink.
* **Fail closed.** A change for an unknown table, or an update that omits an unchanged TOASTed column for a row the replica never saw, rolls back and stops the consumer for a person to decide (`resync` or `quarantine`), instead of skipping and hiding divergence. (An update that carries the whole row is applied as an upsert.)
* **Snapshot after slot creation.** The slot is created first, then the tables are copied in one REPEATABLE READ transaction; the overlap is replayed harmlessly because applying a change is idempotent per primary key (one rare case stops the consumer instead: [DECISIONS](docs/DECISIONS.md), 5). The snapshot is one sink transaction: if it fails, the old replica stays.
* **Additive schema evolution.** A column added mid-stream is added to the replica. Drops, renames and type changes are not propagated.
* **A streaming aggregate with retractions.** Revenue per 5-minute window and order status is maintained inside the sink transaction, subtracting the old row's contribution before adding the new one, because orders are updated and deleted.

## What was measured

All against a real Postgres 16 with logical decoding in Docker; the only simulated part is a seeded random OLTP workload (multi-row transactions, rollbacks, deletes, primary-key updates, TOASTed text, quotes/unicode/brackets, NULLs, late corrections, a column added mid-stream). Full text: [reports/evaluation.md](reports/evaluation.md).

| Experiment | Result |
|---|---|
| **Convergence under crashes.** 4,018 committed + 179 rolled-back transactions, a column added mid-stream, the consumer killed **6 times** (80% after the sink committed and before confirming, 20% in the middle of a transaction) | Replica equals the source row by row in both tables; aggregate equals a batch recompute; the new column was followed. 3,829 transactions applied by the sink |
| **Throughput** (one Python process, one SQL statement per change) | 22,525 changes in 14,257 transactions drained in 471 s = **48 changes/s** |
| **A stopped consumer** (6,000 workload steps while it was down) | The slot retained **10.4 MB** of WAL; catching up replayed 8,884 changes in 143 s; after a checkpoint the retained WAL returned to 0 |
| **A lost slot** (`max_slot_wal_keep_size = 32MB` and more WAL than that written while the consumer was down) | `wal_status = lost`; reading fails with "can no longer get changes from replication slot"; `resync` (new slot, re-snapshot, replay) restores equality |
| **Retraction vs emit-once aggregate** (7,118 changes, 747 windows) | The incremental aggregate equals a batch recompute. An append-only job emitting each window once at the watermark (10 min lateness) would have published a wrong or missing value for **736 of 747 windows** (433 never published), total revenue 1,631,623 vs 1,987,689 (**-17.9%**) |

The test suite has 41 tests (decoder, sink, and Postgres integration); the 7 integration tests skip, loudly, when no Postgres with logical decoding is reachable.

## What this does NOT prove

* **48 changes/s is not a statement about CDC.** It is a laptop, a Python consumer and per-row SQL against DuckDB, one source transaction per sink transaction. I did not profile it, so I cannot say which part dominates. A production consumer batches, parallelises per key, and uses a purpose-built sink.
* **The emit-once result is a property of this workload.** The generator updates and deletes *uniformly random old orders*, so most changes land in windows an append-only job has already closed (5,607 of 7,118). In a feed where corrections are rare or recent, the error would be far smaller. The point is the mechanism (a windowed job that never retracts cannot be right once rows change), not the 17.9%.
* **Scalar columns only.** `TRUNCATE`, array columns, and dates Python cannot represent (`infinity`, BC) stop the consumer with a `DecodeError`; the [runbook](docs/RUNBOOK.md) says what to do.
* **`test_decoding` is a testing plugin.** Production setups use `pgoutput` or `wal2json`, usually through Debezium. The consumer's contract does not depend on it, so the parser is the only part to replace, but I did not do it and did not run against Debezium or Kafka.
* **One consumer, one slot, two tables, one source database.** No parallel consumers (per-key ordering across partitions), no schema registry, no heartbeat for idle slots, no soft-delete or history tables, no exactly-once to an external system without transactions.
* **Crash points are the ones I injected** (after commit before confirm; inside a transaction). I did not inject a crash in the source, network partitions or disk-full on the replica.
* **One run per experiment**, single machine; the workload is seeded, so it repeats, but the timings do not.
* **One integration test (`test_lag_is_visible_and_drains`) failed once in a full run; I could not reproduce it then and weakened its assertion. I have now reproduced it and found the cause.** `lag_bytes` counts all WAL after `confirmed_flush_lsn`; after a burst of inserts, autovacuum's auto-ANALYZE writes catalog WAL (`pg_class`, `pg_statistic`) that logical decoding never emits. It can land after the last decoded commit, so there is nothing to apply, the confirmed position cannot advance, and the lag does **not** fall even if you wait. In 5 loose iterations I saw it once (51,608 bytes with 0 transactions pending, larger than the initial 47,416, so **the earlier weakened assertion would have failed too**); `pg_waldump` showed the range was writes to `pg_class`, `pg_statistic` and its index. The test now asserts the real consumer property (nothing decodable pending, and `confirmed_flush_lsn` reached the last decoded commit), and a new test, `test_lag_counts_wal_the_consumer_will_never_receive`, triggers the cause with `ANALYZE`. Limit: I did not do 25 + 25 full runs (the machine was slow) and did not measure how often the event happens.

## Run it

```bash
docker compose up -d                       # Postgres 16 with logical decoding on 127.0.0.1:5435
python -m venv .venv && .venv/Scripts/python -m pip install -r requirements.txt     # duckdb, psycopg
python -m cdcstream setup                  # schema + history, THEN the slot, THEN the snapshot
python -m cdcstream workload --steps 500 --add-column
python -m cdcstream run                    # drain the slot into the replica
python -m cdcstream verify                 # row-by-row diff + aggregate vs recompute (exit 1 if different)
python -m cdcstream status                 # slot lag and retained WAL
python -m cdcstream resync                 # after a lost slot
python -m cdcstream quarantine --reason "..." # record the transaction the consumer stops on and move past it
python -m cdcstream evaluate               # regenerates reports/evaluation.md (~20 minutes)
python -m unittest discover -s tests       # 41 tests (~3 minutes with Postgres up)
docker compose down -v
```

**Warning:** a replication slot that nobody consumes makes Postgres keep WAL until the disk fills. Stop the consumer and drop the slot (`docker compose down -v` does) when you finish, and set `max_slot_wal_keep_size` anywhere that is not a laptop.

## Layout

```
cdcstream/decode.py     parser of test_decoding output (quotes, brackets, unicode, PK change, TOAST markers)
cdcstream/source.py     PgSource (real slot) and FakeSource (same contract, with misbehaviour switches)
cdcstream/sink.py       DuckDB replica + incremental aggregate + checkpoint, one transaction per source transaction
cdcstream/pipeline.py   consumer loop, snapshot, fault injection
cdcstream/workload.py   seeded OLTP generator with the awkward cases
cdcstream/verify.py     reconciliation by diff, not by count
cdcstream/evaluate.py   the five experiments above
docs/                   DECISIONS, RUNBOOK, CONFIGURATION, enterprise-qa, risk-matrix
```

Part of a portfolio of data-engineering projects: [modelado-dimensional-escala](https://github.com/crisvd/modelado-dimensional-escala), [rag-ingesta-incremental](https://github.com/crisvd/rag-ingesta-incremental) (whose change-feed format this pipeline could produce), [lakehouse-chile](https://github.com/crisvd/lakehouse-chile).
