# sole-writer

A hardened SQLite sole-writer kernel for Rust (`sqlx` + `tokio`):

- **One writer task** owns the single writable SQLite WAL connection (`synchronous = FULL`), applying typed `WriteCommand`s one at a time in admission order inside transactions managed by `transact`.
- **Bounded admission** rejects writes immediately (`WriteError::Unavailable`) when the queue is full or shutting down, and bounds caller queue wait (`WriteError::OutcomeUnknown`) without cancelling already-admitted writes.
- **Enforced read-only pool** (`read_only(true)` + `PRAGMA query_only = ON`) plus a dedicated 1-connection health pool so saturated readers never block readiness probes.
- **Clean WAL / Litestream shutdown ordering**: closes admission, drains all admitted writes, closes read pools first, and closes the writable connection last so SQLite checkpoints cleanly.
- **`ReadOnlyDatabase`** handle for strictly read-only services sharing the same enforced read pool and dedicated health connection.
- **Opt-in `durable` feature** (`features = ["durable"]`): file-backed append-only command journal (`O_NOFOLLOW`, `0o600`/`0o700` permissions, SHA-256 header and payload checksums, idempotent replay via `write_operation_receipts`).
- **Opt-in `test-support` feature** (dev-dependency only): deterministic write-fault injection (`hold`, `fill_queue`, `fail_commit_after`, `execute`, `WriterClock::pin`, `Writer::abort_for_test`).

## Feature flags

| Feature | Default | Purpose |
| --- | --- | --- |
| `durable` | off | File-backed durable command journal and idempotent receipts (`write_operation_receipts`) |
| `test-support` | off | Write-fault injection seams for integration tests (enable only in `[dev-dependencies]`) |

## Quick sketch

```rust,ignore
use std::sync::Arc;
use sole_writer::{Database, NoopObserver, OpenOptions, WriteCommand, WriterContext, Applied, transact};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

enum MyMutation {
    CreateItem {
        label: String,
        respond_to: oneshot::Sender<Result<i64, sole_writer::WriteError>>,
    },
}

impl WriteCommand for MyMutation {
    fn apply<'a>(self: Box<Self>, cx: &'a mut WriterContext<'_>) -> Applied<'a> {
        Box::pin(async move {
            match *self {
                Self::CreateItem { label, respond_to } => {
                    transact(cx, respond_to, async |conn| {
                        let id = sqlx::query_scalar("INSERT INTO items(label) VALUES (?) RETURNING id")
                            .bind(&label)
                            .fetch_one(conn)
                            .await?;
                        Ok(id)
                    })
                    .await
                }
            }
        })
    }
}
```

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
