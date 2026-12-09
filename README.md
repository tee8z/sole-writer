# sole-writer

A hardened SQLite sole-writer kernel for Rust (`sqlx` + `tokio`):

- **One writer task** owns the single writable SQLite WAL connection (`synchronous = FULL`), applying typed `WriteCommand`s one at a time in admission order inside transactions managed by `transact`.
- **Bounded admission** rejects writes immediately (`WriteError::Unavailable`) when the queue is full or shutting down, and bounds caller queue wait (`WriteError::OutcomeUnknown`) without cancelling already-admitted writes.
- **Enforced read-only pool** (`read_only(true)` + `PRAGMA query_only = ON`) plus a dedicated 1-connection health pool so saturated readers never block readiness probes.
- **Clean WAL / Litestream shutdown ordering**: closes admission, drains all admitted writes, closes read pools first, and closes the writable connection last so SQLite checkpoints cleanly.
- **`ReadOnlyDatabase`** handle for strictly read-only services sharing the same enforced read pool and dedicated health connection.
- **Opt-in `durable` feature** (`features = ["durable"]`): file-backed append-only command journal (`O_NOFOLLOW`, `0o600`/`0o700` permissions, SHA-256 header and payload checksums, idempotent replay via `write_operation_receipts`).
- **Opt-in `test-support` feature** (dev-dependency only): deterministic write-fault injection (`hold`, `fill_queue`, `fail_commit_after`, `execute`, `WriterClock::pin`, `Writer::abort_for_test`).

## Recommended pattern: hide the plumbing behind a domain `Store`

HTTP handlers, workers, and business logic should **never** construct `WriteCommand`s, `oneshot` channels, or call `transact` directly.

Instead, wrap `Database` in a small domain `Store` struct that exposes ordinary async methods for reads and writes, keeping the `Mutation` enum and SQL private inside the store module:

```rust,ignore
// src/items/store.rs
use sole_writer::{transact, Applied, Database, WriteCommand, WriteError, WriterContext};
use tokio::sync::oneshot;

/// Domain-facing handle handed to handlers and services.
/// Callers see only typed async methods — no channels, locks, or transactions.
#[derive(Clone)]
pub struct ItemStore {
    db: Database,
}

#[derive(Debug, thiserror::Error)]
pub enum ItemError {
    #[error("item already exists")]
    Duplicate,
    #[error(transparent)]
    Write(#[from] WriteError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
}

impl ItemStore {
    pub fn new(db: Database) -> Self {
        Self { db }
    }

    /// Reads run concurrently against the enforced read-only pool (`query_only = ON`).
    pub async fn list(&self) -> Result<Vec<(i64, String)>, sqlx::Error> {
        sqlx::query_as("SELECT id, label FROM items ORDER BY id")
            .fetch_all(self.db.readers())
            .await
    }

    /// Writes are admitted to the sole writer behind bounded backpressure.
    pub async fn create(&self, label: String) -> Result<i64, ItemError> {
        self.db
            .mutations()
            .send(
                |respond_to| Mutation::Create { label, respond_to },
                ItemError::Write(WriteError::OutcomeUnknown),
            )
            .await
    }
}

/// Private to the store module: every write this domain can perform.
enum Mutation {
    Create {
        label: String,
        respond_to: oneshot::Sender<Result<i64, ItemError>>,
    },
}

impl WriteCommand for Mutation {
    fn apply<'a>(self: Box<Self>, cx: &'a mut WriterContext<'_>) -> Applied<'a> {
        Box::pin(async move {
            match *self {
                Self::Create { label, respond_to } => {
                    let now = cx.now();
                    transact(cx, respond_to, async |conn| {
                        let exists: bool = sqlx::query_scalar(
                            "SELECT EXISTS(SELECT 1 FROM items WHERE label = ?)",
                        )
                        .bind(&label)
                        .fetch_one(&mut *conn)
                        .await?;
                        if exists {
                            return Err(ItemError::Duplicate);
                        }
                        let id = sqlx::query_scalar(
                            "INSERT INTO items(label, created_at) VALUES (?, ?) RETURNING id",
                        )
                        .bind(&label)
                        .bind(now.unix_timestamp())
                        .fetch_one(&mut *conn)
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

At startup, open the database once, supervise `Writer::run(shutdown)` alongside your server, and hand `ItemStore::new(db)` to your routes:

```rust,ignore
use std::sync::Arc;
use sole_writer::{Database, NoopObserver, OpenOptions};
use tokio_util::sync::CancellationToken;

let (db, writer) = Database::open(
    OpenOptions::new("state/app.sqlite3", 64),
    async |conn| {
        sqlx::migrate!("./migrations").run_direct(None, conn, false).await?;
        Ok(())
    },
    Arc::new(NoopObserver),
)
.await?;

let store = ItemStore::new(db.clone());
let shutdown = CancellationToken::new();

// Handlers only ever see `store`:
//   let id = store.create("hull-1".into()).await?;
//   let items = store.list().await?;

// On shutdown: cancel `shutdown` and await `writer.run(shutdown)` so admitted
// writes drain and read pools close before the writable connection checkpoints.
writer.run(shutdown).await?;
```

## Feature flags

| Feature | Default | Purpose |
| --- | --- | --- |
| `durable` | off | File-backed durable command journal and idempotent receipts (`write_operation_receipts`) |
| `test-support` | off | Write-fault injection seams for integration tests (enable only in `[dev-dependencies]`) |

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
