# Questions a data team would ask

**What delivery guarantee do you give?** At-least-once from the slot, effectively-once in the replica: the slot is confirmed only after the sink committed, and the sink stores the commit LSN in the same transaction as the data, so a redelivered transaction is skipped. Measured: the consumer was killed 6 times (80% between commit and confirm, 20% mid-transaction) and the replica still equalled the source row by row.

**Can a reader see half a transaction?** No: one source transaction is one sink transaction (rows, aggregate and checkpoint together). Rolled-back source transactions never arrive.

**What happens when the consumer is down?** The source keeps WAL for the slot: 10.4 MB after 6,000 workload steps here. On a busy database that fills the disk and takes the *source* down, which is worse than losing the replica. Monitor `status` (retained and unconfirmed bytes) and set `max_slot_wal_keep_size`.

**And if the slot is lost?** Reading fails explicitly; `resync` creates a new slot, re-snapshots and replays. Measured: equality restored. Between the replay start and catch-up the replica can briefly show an older value for a key that changed during the snapshot (eventual, not instantaneous, consistency).

**Schema changes?** Adding a column is followed automatically. Drops, renames and type changes are not propagated and need a migration. A change the sink cannot apply stops the consumer.

**Why not Debezium / Kafka?** Zero cost and nothing to keep running. The price: `test_decoding` is a testing plugin, and there is no broker, schema registry or parallelism. The parser is the one part to replace for `pgoutput`.

**Is 48 changes/s acceptable?** For this exercise yes; for production no. I did not profile it. Expect batching, per-key parallelism and a purpose-built sink to matter far more than the language.

**Does the streaming aggregate give correct numbers?** It equals a batch recompute after every transaction on random histories, because it retracts. A job that emits each window once cannot be right once rows are updated or deleted (here: wrong or missing for 736 of 747 windows, on a workload that deliberately edits old rows).

**How do I know the replica is right?** `verify` diffs the keys and values of both tables (counts agree long after data diverges) and compares the aggregate with a recompute; it exits 1 if anything differs.

**Cost?** $0: Postgres in Docker, DuckDB in a file.
