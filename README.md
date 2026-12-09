# sole-writer

A hardened SQLite sole-writer kernel for Rust (`sqlx` + `tokio`):

- **One writer task** owns the single writable SQLite WAL connection (`synchronous = FULL`), applying typed `WriteCommand`s one at a time in admission order inside transactions managed by `transact`.
- **Bounded admission** rejects writes immediately (`WriteError::Unavailable`) when the queue is full or shutting down, and bounds caller queue wait (`WriteError::OutcomeUnknown`) without cancelling already-admitted writes.
- **Enforced read-only pool** (`read_only(true)` + `PRAGMA query_only = ON`) plus a dedicated 1-connection health pool so saturated readers never block readiness probes.
- **Clean WAL / Litestream shutdown ordering**: closes admission, drains all admitted writes, closes read pools first, and closes the writable connection last so SQLite checkpoints cleanly.
- **`ReadOnlyDatabase`** handle for strictly read-only services sharing the same enforced read pool and dedicated health connection.
- **Opt-in `durable` feature** (`features = ["durable"]`): file-backed append-only command journal (`O_NOFOLLOW`, `0o600`/`0o700` permissions, SHA-256 header and payload checksums, idempotent replay via `write_operation_receipts`).
- **Opt-in `test-support` feature** (dev-dependency only): deterministic write-fault injection (`hold`, `fill_queue`, `fail_commit_after`, `execute`, `WriterClock::pin`, `Writer::abort_for_test`).

## Recommended layout: separate SQL (`store.rs`) from writer wiring (`db.rs`)

Keep SQL queries, sole-writer plumbing, and application handlers in separate layers:

1. **`store.rs`** holds **all SQL queries** (reads on `&SqlitePool`, writes on `&mut SqliteConnection`) — zero `sole-writer`, channel, or transaction-queue code.
2. **`db.rs`** **wires `sole_writer::Database` and your stores together** — owns the `WriteCommand` dispatch and `transact(...)` calls, with zero SQL.
3. **Handlers and workers** only see `AppDb` and call plain async methods.

### 1. Pure SQL store (`src/items/store.rs`)

```rust,ignore
// src/items/store.rs — all DB queries live here; no sole-writer imports.
use sqlx::{FromRow, SqliteConnection, SqlitePool};
use time::OffsetDateTime;

#[derive(Debug, Clone, FromRow)]
pub struct Item {
    pub id: i64,
    pub label: String,
    pub priority: i64,
    pub notes: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct NewItem {
    pub label: String,
    pub priority: i64,
    pub notes: Option<String>,
}

#[derive(Clone, Default)]
pub struct ItemStore;

#[derive(Debug, thiserror::Error)]
pub enum ItemError {
    #[error("item not found")]
    NotFound,
    #[error("item already exists")]
    Duplicate,
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
}

impl ItemStore {
    pub async fn list(&self, pool: &SqlitePool) -> Result<Vec<Item>, sqlx::Error> {
        sqlx::query_as(
            "SELECT id, label, priority, notes, created_at FROM items ORDER BY id",
        )
        .fetch_all(pool)
        .await
    }

    /// Full-object write: inserts a `NewItem` and returns the stored `Item`.
    pub async fn create(
        &self,
        conn: &mut SqliteConnection,
        item: &NewItem,
        now: OffsetDateTime,
    ) -> Result<Item, ItemError> {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM items WHERE label = ?)")
                .bind(&item.label)
                .fetch_one(&mut *conn)
                .await?;
        if exists {
            return Err(ItemError::Duplicate);
        }
        sqlx::query_as(
            "INSERT INTO items(label, priority, notes, created_at) \
             VALUES (?, ?, ?, ?) \
             RETURNING id, label, priority, notes, created_at",
        )
        .bind(&item.label)
        .bind(item.priority)
        .bind(&item.notes)
        .bind(now.unix_timestamp())
        .fetch_one(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Single-field write: updates just one column on an existing item.
    pub async fn rename(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
        label: &str,
    ) -> Result<(), ItemError> {
        let updated = sqlx::query("UPDATE items SET label = ? WHERE id = ?")
            .bind(label)
            .bind(id)
            .execute(&mut *conn)
            .await?
            .rows_affected();
        if updated == 0 {
            return Err(ItemError::NotFound);
        }
        Ok(())
    }
}
```

### 2. Wire stores to the sole writer (`src/db.rs`)

```rust,ignore
// src/db.rs — injects the store alongside sole-writer; zero SQL here.
use sole_writer::{transact, Applied, Database, WriteCommand, WriteError, WriterContext};
use tokio::sync::oneshot;

use crate::items::store::{Item, ItemError, ItemStore, NewItem};

#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error(transparent)]
    Item(#[from] ItemError),
    #[error(transparent)]
    Write(#[from] WriteError),
}

/// Application database facade handed to handlers and workers.
#[derive(Clone)]
pub struct AppDb {
    db: Database,
    items: ItemStore,
}

impl AppDb {
    pub fn new(db: Database, items: ItemStore) -> Self {
        Self { db, items }
    }

    /// Reads run concurrently against the enforced read-only pool (`query_only = ON`).
    pub async fn list_items(&self) -> Result<Vec<Item>, sqlx::Error> {
        self.items.list(self.db.readers()).await
    }

    /// Full-object write admitted to the sole writer behind bounded backpressure.
    pub async fn create_item(&self, item: NewItem) -> Result<Item, DbError> {
        let items = self.items.clone();
        self.db
            .mutations()
            .send(
                |respond_to| Mutation::CreateItem {
                    items,
                    item,
                    respond_to,
                },
                DbError::Write(WriteError::OutcomeUnknown),
            )
            .await
    }

    /// Single-field write on the same sole writer.
    pub async fn rename_item(&self, id: i64, label: String) -> Result<(), DbError> {
        let items = self.items.clone();
        self.db
            .mutations()
            .send(
                |respond_to| Mutation::RenameItem {
                    items,
                    id,
                    label,
                    respond_to,
                },
                DbError::Write(WriteError::OutcomeUnknown),
            )
            .await
    }
}

enum Mutation {
    CreateItem {
        items: ItemStore,
        item: NewItem,
        respond_to: oneshot::Sender<Result<Item, DbError>>,
    },
    RenameItem {
        items: ItemStore,
        id: i64,
        label: String,
        respond_to: oneshot::Sender<Result<(), DbError>>,
    },
}

impl WriteCommand for Mutation {
    fn apply<'a>(self: Box<Self>, cx: &'a mut WriterContext<'_>) -> Applied<'a> {
        Box::pin(async move {
            match *self {
                Self::CreateItem {
                    items,
                    item,
                    respond_to,
                } => {
                    let now = cx.now();
                    transact(cx, respond_to, async |conn| {
                        items.create(conn, &item, now).await.map_err(DbError::from)
                    })
                    .await
                }
                Self::RenameItem {
                    items,
                    id,
                    label,
                    respond_to,
                } => {
                    transact(cx, respond_to, async |conn| {
                        items.rename(conn, id, &label).await.map_err(DbError::from)
                    })
                    .await
                }
            }
        })
    }
}
```

### 3. Startup and callers (`src/main.rs`)

```rust,ignore
use std::sync::Arc;
use sole_writer::{Database, NoopObserver, OpenOptions};
use tokio_util::sync::CancellationToken;

use crate::{
    db::AppDb,
    items::store::{ItemStore, NewItem},
};

let (db, writer) = Database::open(
    OpenOptions::new("state/app.sqlite3", 64),
    async |conn| {
        sqlx::migrate!("./migrations").run_direct(None, conn, false).await?;
        Ok(())
    },
    Arc::new(NoopObserver),
)
.await?;

let app_db = AppDb::new(db, ItemStore);
let shutdown = CancellationToken::new();

// Handlers and workers only see `app_db`:
//   let item = app_db.create_item(NewItem {
//       label: "hull-1".into(),
//       priority: 1,
//       notes: Some("initial drydock".into()),
//   }).await?;
//   app_db.rename_item(item.id, "hull-1a".into()).await?;
//   let items = app_db.list_items().await?;

// On shutdown: cancel `shutdown` and await `writer.run(shutdown)` so admitted
// writes drain and read pools close before the writable connection checkpoints.
writer.run(shutdown).await?;
```

In larger multi-domain apps, each domain can keep its own `store.rs` (SQL) and `writes.rs` (`Mutation` + `WriteCommand`) and wire them all onto the same `sole_writer::Database` in `db.rs`.

## Feature flags

| Feature | Default | Purpose |
| --- | --- | --- |
| `durable` | off | File-backed durable command journal and idempotent receipts (`write_operation_receipts`) |
| `test-support` | off | Write-fault injection seams for integration tests (enable only in `[dev-dependencies]`) |

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
