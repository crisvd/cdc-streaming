# Configuration

| Setting | Where | Default | Effect / what is safe to change |
|---|---|---|---|
| Source DSN | env `CDC_PG_DSN` | `127.0.0.1:5435`, db `cdc`, user `postgres` | Where the CLI, the evaluation and the tests connect. Dev password only; never reuse |
| Replica path | env `CDC_REPLICA` | `work/replica.duckdb` | The DuckDB file. `setup` deletes it |
| Tables | `TABLES` in `cli.py` | `customers`, `orders` | Replicated tables; a change for any other table fails closed |
| Slot name | `PgSource(slot=...)` | `cdc_slot` | One consumer per slot. Two consumers on one slot would split the stream |
| Batch size | `run --batch` | about 1000 changes per peek (Postgres finishes the transaction it is in) | Bigger batches amortise the peek; a crash redelivers at most one batch |
| Window / lateness | `AggSpec.window_s`, `allowed_lateness_s` | 300 s / 600 s | Tumbling window size, and the watermark delay used by the *emit-once comparison*. The incremental aggregate itself is retraction-based and does not depend on lateness |
| Workload | `workload --steps --seed --add-column` | 500 / 2 / off | Seeded: the same seed gives the same statements |
| Postgres settings | `docker-compose.yml` | `wal_level=logical`, `max_replication_slots=4`, `max_wal_senders=4`, `shared_buffers=256MB`, `max_wal_size=1GB` | `wal_level=logical` is required. Set `max_slot_wal_keep_size` in any real deployment (the evaluation sets 32 MB temporarily to provoke a lost slot, then resets it) |
| Port | `docker-compose.yml` | `127.0.0.1:5435` | Bound to localhost only |

**What not to change lightly:** the order *peek -> apply -> advance* (swapping it loses data on a crash); the one-source-transaction-per-sink-transaction rule; the fail-closed behaviour.
