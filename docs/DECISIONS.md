# Decisions and their reasons

**1. Logical decoding with `test_decoding`, read with `pg_logical_slot_peek_changes`.**
It ships with Postgres: no extension, no Kafka, no Debezium, nothing to pay for or keep running. The cost is that `test_decoding` is a *testing* plugin (text output, no stable format promise); production setups use `pgoutput` or `wal2json`, usually through Debezium. The consumer's contract (ordered transactions, commit LSN) does not depend on the plugin, so the parser is the only part to replace. The parser is tested on quotes, brackets, unicode, empty strings, a primary-key change and TOAST markers.

**2. Peek, apply, then advance. Never advance first.**
The slot position is confirmed only after the sink committed. A crash between the two redelivers the same transactions: delivery is **at-least-once**. The sink stores the last applied commit LSN in the *same DuckDB transaction* as the data, so a redelivered transaction is recognised and skipped: the *effect* is exactly-once. Doing it the other way (advance, then apply) turns a crash into silent data loss.

**3. One source transaction = one sink transaction.**
Replica rows, the aggregate and the checkpoint commit together or not at all. A consumer that dies in the middle of a transaction leaves nothing behind (tested), and a reader of the replica never sees half of a transaction.

**4. Fail closed.**
A change for an unknown table, or an update that omits a TOASTed column for a row the replica never saw, raises `ApplyError` and rolls back. The consumer stops and a person decides (`quarantine` records the transaction and moves past it, `resync` re-snapshots). Skipping automatically would be faster and would hide divergence.

**5. Snapshot after slot creation, replay overlap, no special handover.**
The slot is created first, then the tables are copied in one REPEATABLE READ transaction. Changes committed between the two are in both the snapshot and the slot; replaying them is harmless because applying a change is idempotent per primary key and the final state of a key is decided by its last change. (Between the replay start and catch-up the replica can briefly show an older value for such a key: eventual, not instantaneous, consistency. Tested.) One exception stops the consumer rather than replaying: a row updated without touching its TOASTed column and then deleted, both between the slot and the snapshot. The snapshot no longer has the row, so the replayed update fails closed (4); `resync` again. The copy itself is one sink transaction, and columns added at the source are added to the replica first.

**6. Schema evolution: additive only.**
A new column in the events is added to the replica. Drops, renames and type changes are **not** propagated; they need a human and a migration. The mid-stream `ADD COLUMN` is in the workload.

**7. The aggregate is maintained with retractions, inside the sink transaction.**
Orders are updated and deleted, so a window's revenue must be able to go *down*. The sink reads the old row before applying a change, subtracts it from its old window and adds the new one to its (possibly different) window. It is compared with a batch recompute after every transaction on random histories. The alternative that most streaming tutorials show (emit each window once when the watermark passes) is measured in the evaluation: it publishes wrong or missing values whenever a change lands in a window that has already been published.

**8. Not built:** parallel consumers (ordering per key across partitions), exactly-once to an external system that has no transactions, a schema registry, `pgoutput`, heartbeat tables for idle slots, soft-delete/history tables. The README says so.
