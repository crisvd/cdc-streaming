# Runbook

| Symptom | First look | Likely cause | Do |
|---------|-----------|--------------|----|
| `status` shows `unconfirmed` growing | `python -m cdcstream status` | consumer stopped or slower than the source | start/scale the consumer; **watch retained WAL**: a stopped slot makes Postgres keep WAL until the disk fills |
| `wal_status = lost` or `cannot read slot` | `status`, Postgres log | slot exceeded `max_slot_wal_keep_size` | `python -m cdcstream resync` (new slot, re-snapshot, replay), then `verify` |
| `ApplyError: unknown table` | consumer output | a table was added to the publication/slot scope or the schema changed | add a `TableSpec`, or `python -m cdcstream quarantine --reason "..."` to record the transaction in `_cdc_dlq` and move past it: **all** its changes are lost to the replica |
| `ApplyError: ... unsent columns ... not in the replica` | consumer output | replica is missing a row an update refers to (snapshot gap) | `resync` |
| `DecodeError: not a change line: '... TRUNCATE ...'` | consumer output | a replicated table was truncated; not supported | `resync` (the snapshot copies the truncated table) |
| `DecodeError: unsupported ... value` or `cannot parse column` | consumer output | an `infinity`/BC date or an array column | correct the value or the column at the source, then `resync`; `quarantine` cannot help, the transaction is never decoded |
| `verify` reports DIFFERENT | `verify` prints missing/extra/different keys | consumer bug, manual write on the replica, lost slot | `resync`; then find the cause before trusting the replica again |
| Replica ahead of the source | `verify` shows `extra` | someone wrote to the replica | the replica is read-only by convention; `resync` |

Always set `max_slot_wal_keep_size` in production: without it an abandoned slot eventually fills the source's disk and takes the *source* down, which is worse than losing the replica.

Idle source: a slot only advances when there are changes to confirm; on a quiet database the retained WAL can still grow because of other tables' traffic. A heartbeat write is the usual fix and is **not** implemented here.
