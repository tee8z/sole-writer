# sole-writer

[![crates.io](https://img.shields.io/crates/v/sole-writer.svg)](https://crates.io/crates/sole-writer)
[![docs.rs](https://docs.rs/sole-writer/badge.svg)](https://docs.rs/sole-writer)
[![CI](https://github.com/tee8z/sole-writer/actions/workflows/ci.yml/badge.svg)](https://github.com/tee8z/sole-writer/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/crates/l/sole-writer.svg)](#license)

Zero-dependency sole-writer kernel for Rust with bounded admission, strict FIFO serialization, two first-class SQLite backends (`sqlx` + `tokio`, and `rusqlite`), and an opt-in crash-safe durable message journal across every layer.

SQLite — like append-only logs, embedded single-writer stores, and thread-affine `!Sync` handles — only allows one writer at a time. Instead of letting concurrent tasks or threads fight over `SQLITE_BUSY` locks or coarse mutexes, `sole-writer` routes all writes through a single bounded writer while reads run concurrently on an enforced read-only pool.

- **Zero-dependency `SoleWriter<T>` core (`default-features = false`)** — pure `std` dedicated writer thread with bounded FIFO backpressure (`QueueError::Unavailable`), bounded caller wait (`QueueError::OutcomeUnknown`), graceful drain returning `T`, observer hooks, and an async-runtime-agnostic `write_async(...).await` future.
- **Two first-class SQLite backends** — async `sqlx` + `tokio` (default) and synchronous `rusqlite` (`rusqlite-bundled`, plus zero-dep `write_async` for async callers), both with WAL + `synchronous = FULL`, `PRAGMA foreign_keys = ON`, `BEGIN IMMEDIATE` transactions, enforced read-only pools (`query_only = ON`), isolated health connections, and reader-draining WAL / Litestream shutdown.
- **Zero-boilerplate `#[sole_writer::write]` macro** — keep all SQL in plain `sqlx` or `rusqlite` store functions and wire them into your DB facade with one attribute on either `async fn` or sync `fn` methods.
- **Crash-safe `durable` journal across all three layers** — file-backed `SOLEWQ01` message journal with idempotent receipts (`Queued` / `Succeeded` / `Rejected`) that works standalone on any `SoleWriter<T>` (`durable::generic`, zero SQLite/Tokio/sqlx), on `rusqlite` (`rusqlite::Database::open_durable`), and on `sqlx-sqlite` (`Database::open_durable`) — wire-compatible on disk across both SQLite backends.
- **Opt-in extras** — `ReadOnlyDatabase` for read-only services and `test-support` for deterministic write-fault injection across all backends.

## Quick start

Keep migration and facade construction in your store's `SqliteStore` implementation.
Startup owns one running database, and each worker gets a clone of the facade.

```rust,ignore
let app = ManagedDatabase::new(OpenOptions::new("state/app.sqlite3", 64), ItemStore).await?;
serve(app.handle()).await;
app.shutdown().await?;
```

For synchronous SQLite, import `sole_writer::rusqlite::ManagedDatabase` and omit both
`.await`s. Use `OpenOptions::observer(...)` to enable telemetry. For a supervisor
that needs to notice early SQLx writer failure, run `app.run(shutdown)` alongside
the server after cloning the facade.

### A typed counter

Implement `WriteHandler<M>` on your resource. The handler defines the reply
and error types for each input.

```rust
use sole_writer::{QueueError, TypedWriter, WriteHandler, WriterOptions};
use std::time::SystemTime;

enum Request { Set(i64), Add(i64) }
struct Counter(i64);

impl WriteHandler<Request> for Counter {
    type Output = i64;
    type Error = QueueError;

    fn handle(&mut self, request: Request, _: SystemTime) -> Result<i64, QueueError> {
        match request {
            Request::Set(n) => self.0 = n,
            Request::Add(n) => self.0 += n,
        }
        Ok(self.0)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let writer = TypedWriter::new(Counter(0), WriterOptions::new(64))?;
    let worker = writer.handle();
    assert_eq!(writer.send(Request::Set(5))?, 5);
    assert_eq!(worker.send(Request::Add(2))?, 7);
    assert_eq!(writer.shutdown()?.0, 7);
    Ok(())
}
```

Use `worker.send_async(message).await` on an async executor. Both paths share
the queue with ordinary closure writes. The handler owns rollback for failed
writes. The core reports the outcome and returns the handler error.

For SQLite transactions, implement the backend's `SqliteMessage` on a request
and call `db.send(request)` (await on SQLx). Set `SqliteStore::App = Database`
and return `db` from `attach` for direct access to `app.send(...)`.
See [both transactional examples](tests/managed.rs).

### Installation

Pick the layer you need in `Cargo.toml` (`v0.4.0`):

```toml
# 1. Async SQLite (`sqlx` + `tokio` + `#[sole_writer::write]` — default)
[dependencies]
sole-writer = "0.4"

# 2. Synchronous SQLite (`rusqlite` + `#[sole_writer::write]` — no Tokio required)
[dependencies]
sole-writer = { version = "0.4", default-features = false, features = ["rusqlite-bundled", "macros"] }
rusqlite = { version = "0.43", features = ["bundled"] }

# 3. Synchronous SQLite + crash-safe durable journal (still no Tokio or sqlx)
[dependencies]
sole-writer = { version = "0.4", default-features = false, features = ["rusqlite-bundled", "macros", "durable"] }
rusqlite = { version = "0.43", features = ["bundled"] }

# 4. Generic zero-dependency sole-writer core (0 external crates; add `"durable"` for generic journal)
[dependencies]
sole-writer = { version = "0.4", default-features = false }
```

See [Feature flags & dependency footprint](#feature-flags--dependency-footprint) for `durable`, `test-support`, and system `libsqlite3` (`rusqlite` without `-bundled`).

---

## Architecture

```text
                       ┌───────────────────────────────────────────────┐
                       │          sole-writer (crate root)             │
                       │  WriteOutcome, WriterObserver, OpenOptions    │
                       └──────────────────────┬────────────────────────┘
                                              │
              ┌───────────────────────────────┼───────────────────────────────┐
              ▼                               ▼                               ▼
  ┌─────────────────────────┐    ┌───────────────────────────┐    ┌──────────────────────────┐
  │   sole_writer::core     │    │  sole_writer::rusqlite    │    │  sole_writer (default)   │
  │   (0 dependencies)      │◀───│  (rusqlite[-bundled])     │    │  (sqlx-sqlite + tokio)   │
  │                         │    │                           │    │                          │
  │ • SoleWriter<T>         │    │ • Database / Writer       │    │ • Database / Writer      │
  │ • WriterHandle<Out>     │    │ • ReadOnlyDatabase        │    │ • ReadOnlyDatabase       │
  │ • WriteFuture<R>        │    │ • ReadPool (pure std)     │    │ • MutationSender         │
  │ • QueueTask<T>          │    │ • #[sole_writer::write]   │    │ • #[sole_writer::write]  │
  │ • durable::generic (opt)│◀───│ • rusqlite::durable (opt) │    │ • durable (opt, sqlx)    │
  └─────────────────────────┘    │ • write_async().await     │    └──────────────────────────┘
                                 └───────────────────────────┘
```

Both SQLite backends follow the **exact same three-layer layout**:

1. **`store.rs`** holds **all SQL queries** — zero `sole-writer`, channel, or queue imports.
2. **`db.rs`** **wires `Database` and your stores together** — annotates write methods with `#[sole_writer::write(conn, now)]` (or `#[sole_writer::write(conn)]`), with zero SQL and no channel or transaction boilerplate.
3. **Handlers and workers** only see `AppDb` and call plain methods.

---

## SQLite with `sqlx` + `tokio` (default)

```toml
[dependencies]
sole-writer = "0.4"
```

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
    /// Caller-supplied key so retries after `WriteError::OutcomeUnknown` never duplicate rows.
    pub idempotency_key: String,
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

    /// Idempotent full-object write: if `idempotency_key` was already committed, returns
    /// the existing `Item` instead of creating a duplicate.
    pub async fn create(
        &self,
        conn: &mut SqliteConnection,
        item: &NewItem,
        now: OffsetDateTime,
    ) -> Result<Item, ItemError> {
        if let Some(existing) = sqlx::query_as::<_, Item>(
            "SELECT id, label, priority, notes, created_at \
             FROM items WHERE idempotency_key = ?",
        )
        .bind(&item.idempotency_key)
        .fetch_optional(&mut *conn)
        .await?
        {
            return Ok(existing);
        }
        let label_taken: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM items WHERE label = ?)")
                .bind(&item.label)
                .fetch_one(&mut *conn)
                .await?;
        if label_taken {
            return Err(ItemError::Duplicate);
        }
        sqlx::query_as(
            "INSERT INTO items(idempotency_key, label, priority, notes, created_at) \
             VALUES (?, ?, ?, ?, ?) \
             RETURNING id, label, priority, notes, created_at",
        )
        .bind(&item.idempotency_key)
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

Put `#[sole_writer::write(conn, now)]` (or `#[sole_writer::write(conn)]`) right above any async method to route it through `self.db` inside a sole-writer transaction — no `Mutation` enum, no `WriteMessage` impl, no `oneshot`, no `transact(...)`, no manual `.clone()` on store fields:

```rust,ignore
// src/db.rs — injects the store alongside sole-writer; zero SQL here.
use sole_writer::{Database, WriteError};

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

impl sole_writer::SqliteStore for ItemStore {
    type App = AppDb;

    async fn migrate(&self, conn: &mut sqlx::SqliteConnection) -> anyhow::Result<()> {
        sqlx::migrate!("./migrations").run_direct(None, conn, false).await?;
        Ok(())
    }

    fn attach(self, db: Database) -> AppDb {
        AppDb { db, items: self }
    }
}

impl AppDb {
    /// Reads run concurrently against the enforced read-only pool (`query_only = ON`).
    pub async fn list_items(&self) -> Result<Vec<Item>, sqlx::Error> {
        self.items.list(self.db.readers()).await
    }

    /// Full-object idempotent write routed through `self.db` on the sole writer.
    #[sole_writer::write(conn, now)]
    pub async fn create_item(&self, item: NewItem) -> Result<Item, DbError> {
        self.items.create(conn, &item, now).await
    }

    /// Single-field write on the same sole writer.
    #[sole_writer::write(conn)]
    pub async fn rename_item(&self, id: i64, label: String) -> Result<(), DbError> {
        self.items.rename(conn, id, &label).await
    }
}
```

Need multiple store operations in one atomic SQLite transaction? Just write them in the same method — `#[sole_writer::write]` automatically clones every referenced `self.<field>` (`self.items`, `self.audit`, …) into the transaction closure:

```rust,ignore
#[sole_writer::write(conn, now)]
pub async fn create_and_audit(&self, item: NewItem) -> Result<Item, DbError> {
    let created = self.items.create(conn, &item, now).await?;
    self.audit.record(conn, created.id, "created", now).await?;
    Ok(created)
}
```

- Using a different field name (or a free function)? Pass `#[sole_writer::write(db = self.writer, conn, now)]`.
- Prefer an explicit command enum per domain (or `sqlx-sqlite` without proc-macros)? Implement `WriteMessage` directly and dispatch via `db.mutations().send(...)` + `transact(...)`, or call `db.write(...)`.

### 3. Startup and callers (`src/main.rs`)

```rust,ignore
use sole_writer::{ManagedDatabase, OpenOptions};
use crate::items::store::ItemStore;

let app = ManagedDatabase::new(OpenOptions::new("state/app.sqlite3", 64), ItemStore).await?;
let item = app.create_item(new_item).await?;
app.rename_item(item.id, "hull-1a".into()).await?;
let items = app.list_items().await?;
app.shutdown().await?;
```

### 4. Idempotent retries & crash-safe `durable` journal

Because `ItemStore::create` keys on `idempotency_key` inside the sole-writer transaction, callers can safely retry both `WriteError::Unavailable` (never admitted) and `WriteError::OutcomeUnknown` (admitted, caller timed out waiting) with the **same** key without duplicating rows:

```rust,ignore
use std::time::Duration;
use sole_writer::WriteError;

async fn create_with_retry(app_db: &AppDb, item: NewItem) -> Result<Item, DbError> {
    let mut backoff = Duration::from_millis(50);
    for attempt in 0..3 {
        match app_db.create_item(item.clone()).await {
            Ok(created) => return Ok(created),
            Err(DbError::Write(WriteError::Unavailable | WriteError::OutcomeUnknown))
                if attempt < 2 =>
            {
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!()
}
```

For operations that must survive a process crash *before* SQLite commits (and return persisted `Queued` / `Succeeded` / `Rejected` receipts across restarts), enable `features = ["durable"]` and use `Database::open_durable` with `db.mutations().durable().submit(operation_id, payload)`.

---

## SQLite with `rusqlite` (synchronous + `write_async` + `durable`)

Want synchronous SQLite with a tiny dependency tree (no Tokio, no sqlx, 2 direct / 16 total crates with bundled `libsqlite3` + proc-macros)? Enable `rusqlite-bundled` and `macros` with `default-features = false` (and add `"durable"` if you want the crash-safe message journal):

```toml
[dependencies]
sole-writer = { version = "0.4", default-features = false, features = ["rusqlite-bundled", "macros"] }
rusqlite = { version = "0.43", features = ["bundled"] }
```

The `rusqlite` backend configures `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = FULL`, and `PRAGMA foreign_keys = ON` on the sole writable connection, runs concurrent reads on an enforced read-only pool (`SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON`) with a dedicated health connection, and on `Writer::shutdown()` drains all admitted writes and waits for checked-out readers to finish before closing the writable connection so SQLite checkpoints and removes `-wal`.

### 1. Pure SQL store (`src/items/store.rs`)

Because `rusqlite::Transaction<'_>` dereferences to `rusqlite::Connection`, store methods take `&rusqlite::Connection` for both reads and writes — with zero `sole-writer` imports:

```rust,ignore
// src/items/store.rs — pure rusqlite queries; no sole-writer imports.
use std::{
    fmt,
    time::{SystemTime, UNIX_EPOCH},
};
use rusqlite::{params, Connection, OptionalExtension};

#[derive(Debug, Clone)]
pub struct Item {
    pub id: i64,
    pub label: String,
    pub priority: i64,
    pub notes: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct NewItem {
    /// Caller-supplied key so retries after `WriteError::OutcomeUnknown` never duplicate rows.
    pub idempotency_key: String,
    pub label: String,
    pub priority: i64,
    pub notes: Option<String>,
}

#[derive(Clone, Default)]
pub struct ItemStore;

#[derive(Debug)]
pub enum ItemError {
    NotFound,
    Duplicate,
    Sqlite(rusqlite::Error),
}

impl fmt::Display for ItemError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("item not found"),
            Self::Duplicate => f.write_str("item already exists"),
            Self::Sqlite(err) => write!(f, "{err}"),
        }
    }
}
impl std::error::Error for ItemError {}
impl From<rusqlite::Error> for ItemError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sqlite(err)
    }
}

fn unix_secs(now: SystemTime) -> i64 {
    now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

impl ItemStore {
    pub fn list(&self, conn: &Connection) -> rusqlite::Result<Vec<Item>> {
        let mut stmt = conn
            .prepare("SELECT id, label, priority, notes, created_at FROM items ORDER BY id")?;
        let rows = stmt.query_map([], |row| {
            Ok(Item {
                id: row.get(0)?,
                label: row.get(1)?,
                priority: row.get(2)?,
                notes: row.get(3)?,
                created_at: row.get(4)?,
            })
        })?;
        rows.collect()
    }

    /// Idempotent full-object write: returns the existing row if `idempotency_key` already ran.
    pub fn create(
        &self,
        conn: &Connection,
        item: &NewItem,
        now: SystemTime,
    ) -> Result<Item, ItemError> {
        if let Some(existing) = conn
            .query_row(
                "SELECT id, label, priority, notes, created_at \
                 FROM items WHERE idempotency_key = ?1",
                [&item.idempotency_key],
                |row| {
                    Ok(Item {
                        id: row.get(0)?,
                        label: row.get(1)?,
                        priority: row.get(2)?,
                        notes: row.get(3)?,
                        created_at: row.get(4)?,
                    })
                },
            )
            .optional()?
        {
            return Ok(existing);
        }
        let label_taken: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM items WHERE label = ?1)",
            [&item.label],
            |row| row.get(0),
        )?;
        if label_taken {
            return Err(ItemError::Duplicate);
        }
        conn.query_row(
            "INSERT INTO items(idempotency_key, label, priority, notes, created_at) \
             VALUES (?1, ?2, ?3, ?4, ?5) \
             RETURNING id, label, priority, notes, created_at",
            params![
                item.idempotency_key,
                item.label,
                item.priority,
                item.notes,
                unix_secs(now),
            ],
            |row| {
                Ok(Item {
                    id: row.get(0)?,
                    label: row.get(1)?,
                    priority: row.get(2)?,
                    notes: row.get(3)?,
                    created_at: row.get(4)?,
                })
            },
        )
        .map_err(Into::into)
    }

    /// Single-field write: updates just one column on an existing item.
    pub fn rename(&self, conn: &Connection, id: i64, label: &str) -> Result<(), ItemError> {
        let updated = conn.execute(
            "UPDATE items SET label = ?1 WHERE id = ?2",
            params![label, id],
        )?;
        if updated == 0 {
            return Err(ItemError::NotFound);
        }
        Ok(())
    }
}
```

### 2. Wire stores to the sole writer (`src/db.rs`)

The exact same `#[sole_writer::write]` attribute works on synchronous `fn` methods — expanding directly to `(self.db).write(move |conn, now| ...)` where `conn` is `&mut rusqlite::Transaction<'_>` and `now` is `SystemTime` (so nested `conn.savepoint()?` also works out of the box):

```rust,ignore
// src/db.rs — injects the store alongside sole_writer::rusqlite; zero SQL here.
use std::fmt;
use sole_writer::rusqlite::{Database, ReadError, WriteError};

use crate::items::store::{Item, ItemError, ItemStore, NewItem};

#[derive(Debug)]
pub enum DbError {
    Item(ItemError),
    Write(WriteError),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Item(err) => write!(f, "{err}"),
            Self::Write(err) => write!(f, "{err}"),
        }
    }
}
impl std::error::Error for DbError {}
impl From<ItemError> for DbError {
    fn from(err: ItemError) -> Self {
        Self::Item(err)
    }
}
impl From<WriteError> for DbError {
    fn from(err: WriteError) -> Self {
        Self::Write(err)
    }
}

/// Application database facade handed to request threads and background workers.
#[derive(Clone)]
pub struct AppDb {
    db: Database,
    items: ItemStore,
}

impl sole_writer::rusqlite::SqliteStore for ItemStore {
    type App = AppDb;
    type Error = rusqlite::Error;

    fn migrate(&self, conn: &mut rusqlite::Connection) -> rusqlite::Result<()> {
        conn.execute_batch(include_str!("../migrations/001_init.sql"))
    }

    fn attach(self, db: Database) -> AppDb {
        AppDb { db, items: self }
    }
}

impl AppDb {
    pub fn is_closed(&self) -> bool { self.db.is_closed() }

    /// Reads run concurrently against the bounded read-only pool (`query_only = ON`).
    pub fn list_items(&self) -> Result<Vec<Item>, ReadError> {
        self.db.read(|conn| self.items.list(conn))
    }

    /// Full-object idempotent write routed through `self.db` on the sole writer thread.
    #[sole_writer::write(conn, now)]
    pub fn create_item(&self, item: NewItem) -> Result<Item, DbError> {
        self.items.create(conn, &item, now)
    }

    /// Single-field write on the same sole writer thread.
    #[sole_writer::write(conn)]
    pub fn rename_item(&self, id: i64, label: String) -> Result<(), DbError> {
        self.items.rename(conn, id, &label)
    }
}
```

Just like the async backend, multiple stores share one atomic `BEGIN IMMEDIATE` transaction simply by calling them in the same method (`#[sole_writer::write]` auto-clones every referenced `self.<field>`), and `#[sole_writer::write(db = self.writer, conn, now)]` targets a custom field or free function.

### 3. Startup, `ReadOnlyDatabase`, and retries (`src/main.rs`)

```rust,ignore
use std::{thread, time::Duration};
use sole_writer::{
    rusqlite::{ManagedDatabase, ReadOnlyDatabase, WriteError},
    OpenOptions,
};
use crate::{
    db::{AppDb, DbError},
    items::store::{Item, ItemStore, NewItem},
};

let app = ManagedDatabase::new(OpenOptions::new("state/app.sqlite3", 64), ItemStore)?;
let item = create_with_retry(&app, new_item)?;

// Safe idempotent retry on `Unavailable` (not admitted) or `OutcomeUnknown` (wait elapsed):
fn create_with_retry(app_db: &AppDb, item: NewItem) -> Result<Item, DbError> {
    let mut backoff = Duration::from_millis(50);
    for attempt in 0..3 {
        match app_db.create_item(item.clone()) {
            Ok(created) => return Ok(created),
            Err(DbError::Write(WriteError::Unavailable)) if app_db.is_closed() => {
                return Err(DbError::Write(WriteError::Unavailable));
            }
            Err(DbError::Write(WriteError::Unavailable | WriteError::OutcomeUnknown))
                if attempt < 2 =>
            {
                thread::sleep(backoff);
                backoff *= 2;
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!()
}

// On shutdown: close admission, drain all admitted writes in FIFO order, and close & drain
// active readers before the writable connection closes so SQLite checkpoints and removes `-wal`.
app.shutdown()?;

// Read-only companion tools or replicas can open the file without a writer thread:
let ro = ReadOnlyDatabase::open("state/app.sqlite3".as_ref(), 4)?;
let count: i64 = ro.read(|conn| conn.query_row("SELECT count(*) FROM items", [], |r| r.get(0)))?;
ro.close();
```

### 4. Calling `rusqlite` from an async runtime without blocking the executor

`sole_writer::rusqlite::Database::write_async` (and `MutationSender::write_async`) is a pure-`std` `async fn` backed by `core::WriteFuture` — you can await `rusqlite` transactions from Tokio, `smol`, `async-std`, or any other executor without blocking worker threads or paying for `spawn_blocking`. Note that `write_async` admits on first poll and does not enforce `OpenOptions::queue_wait` internally (wrap it in your async runtime's timeout if desired; dropping the future after first poll leaves the admitted transaction running to completion with `WriteOutcome::ReplyLost`):

```rust,ignore
use sole_writer::rusqlite::Database;

async fn create_item_async(
    db: &Database,
    items: ItemStore,
    new_item: NewItem,
) -> Result<Item, DbError> {
    db.write_async(move |tx, now| Ok(items.create(tx, &new_item, now)?))
        .await
}
```

### 5. Crash-safe durable journal with `rusqlite` (`features = ["rusqlite-bundled", "durable"]`)

`rusqlite::Database::open_durable` uses the **exact same `SOLEWQ01` binary journal and `write_operation_receipts` table (`RECEIPTS_TABLE_SQL`)** as `sqlx-sqlite` — both SQLite backends are wire-compatible on disk and can recover each other's journals and receipts across restarts:

```rust,ignore
use std::time::SystemTime;
use sole_writer::{
    rusqlite::{
        durable::{ensure_rollback_safe, MessageCodec, Operation, Outcome, RECEIPTS_TABLE_SQL},
        Database, ManagedDatabase, SqliteStore, WriteError,
    },
    OpenOptions,
};
use uuid::Uuid;

struct OrderCommands;
struct PlaceOrder(String);

impl MessageCodec for OrderCommands {
    fn queue(&self) -> &'static str { "orders" }
    fn decode(
        &self,
        payload: &[u8],
    ) -> Result<Box<dyn Operation>, Box<dyn std::error::Error + Send + Sync + 'static>> {
        Ok(Box::new(PlaceOrder(std::str::from_utf8(payload)?.to_owned())))
    }
}

impl Operation for PlaceOrder {
    fn apply(
        &self,
        conn: &mut rusqlite::Transaction<'_>,
        _now: SystemTime,
    ) -> Result<Outcome, WriteError> {
        conn.execute("INSERT INTO orders(sku) VALUES (?1)", [&self.0])?;
        Ok(Outcome::Succeeded)
    }
}

struct Orders;
impl SqliteStore for Orders {
    type App = Database;
    type Error = rusqlite::Error;
    fn migrate(&self, conn: &mut rusqlite::Connection) -> rusqlite::Result<()> {
        conn.execute_batch(RECEIPTS_TABLE_SQL)?;
        conn.execute_batch("CREATE TABLE IF NOT EXISTS orders (sku TEXT NOT NULL);")
    }
    fn attach(self, db: Database) -> Database { db }
}

let db = ManagedDatabase::new_durable(
    OpenOptions::new("state/app.sqlite3", 64), Orders, OrderCommands,
)?;

let op_id = Uuid::new_v4();
let receipt = db.mutations().durable().submit(op_id, b"sku-42".to_vec())?;
let latest = db.mutations().durable().status(op_id)?;

db.shutdown()?;
// Guard schema rollbacks against uncommitted journal bytes:
ensure_rollback_safe("state/app.sqlite3".as_ref())?;
```

---

## Using the zero-dependency `core` (`default-features = false`)

With `default-features = false`, `sole-writer` compiles with **0 direct and 0 transitive dependencies** (pure `std`, no `unsafe`). `SoleWriter<T>` owns any `T: Send + 'static` (no `Sync` or `Clone` required) on one dedicated OS thread with bounded admission, FIFO serialization, observer hooks, and clean shutdown.

```toml
[dependencies]
sole-writer = { version = "0.4", default-features = false }
```

### 1. In-memory state machine, ledger, or cache

Serialize state transitions with bounded backpressure, distinguish domain rejections (`WriteOutcome::RolledBack`) from queue errors via `try_write`, and recover the final `T` on graceful drain:

```rust
use std::collections::HashMap;
use sole_writer::{QueueError, SoleWriter, WriterOptions};

#[derive(Debug, PartialEq, Eq)]
enum LedgerError {
    InsufficientFunds,
    Queue(QueueError),
}
impl From<QueueError> for LedgerError {
    fn from(err: QueueError) -> Self { Self::Queue(err) }
}

let (ledger, handle) = SoleWriter::spawn(
    HashMap::<String, u64>::from([("alice".into(), 100)]),
    WriterOptions::new(64).thread_name("ledger"),
)?;

let balance = ledger.try_write(|balances| {
    let bal = balances.get_mut("alice").unwrap();
    if *bal < 40 {
        return Err(LedgerError::InsufficientFunds);
    }
    *bal -= 40;
    Ok::<_, LedgerError>(*bal)
});
assert_eq!(balance, Ok(60));

// Drains every admitted write in FIFO order and returns the owned HashMap.
let final_balances = handle.shutdown()?;
assert_eq!(final_balances["alice"], 60);
```

### 2. Append-only file / NDJSON audit log

Use `SoleWriter::spawn_with_shutdown` so buffered bytes are flushed and `sync_all()`ed after the last admitted record drains:

```rust,ignore
use std::{
    fs::OpenOptions,
    io::{BufWriter, Write},
};
use sole_writer::{SoleWriter, WriterOptions};

let file = OpenOptions::new().create(true).append(true).open("audit.ndjson")?;
let (audit, handle) = SoleWriter::spawn_with_shutdown(
    BufWriter::new(file),
    WriterOptions::new(256).thread_name("audit-log"),
    |mut buf| {
        buf.flush()?;
        buf.into_inner()?.sync_all()?;
        Ok(())
    },
)?;

audit.write(|buf| writeln!(buf, r#"{{"event":"order_placed","id":42}}"#))??;
handle.shutdown()?;
```

### 3. Single-writer embedded stores & thread-affine / `!Sync` handles

Because `SoleWriter<T>` only requires `T: Send + 'static` (never `Sync`), it cleanly owns single-writer embedded engines (`redb`, LMDB/`heed`, DuckDB) or `!Sync` OS/hardware/FFI resources (a serial port, a single protocol socket, or a C library context) with bounded admission instead of unbounded lock queues:

```rust,ignore
use sole_writer::{SoleWriter, WriterOptions};

// `Handle` may be `!Sync` (e.g. a `redb::Database` write handle, `duckdb::Connection`,
// serial port, single framed TCP stream, or FFI context).
let (writer, handle) = SoleWriter::spawn_with_shutdown(
    open_exclusive_handle()?,
    WriterOptions::new(32).thread_name("device-io"),
    |mut dev| {
        dev.flush_and_close()?;
        Ok(())
    },
)?;

let ack = writer.write(|dev| dev.send_frame(b"PING"))??;
handle.shutdown()?;
```

### 4. Calling `SoleWriter` from any async runtime (no Tokio required)

`SoleWriter::write_async` (and `write_async_at`) returns a zero-dependency `WriteFuture<R>` implementing `std::future::Future`, so any async runtime can await serialized writes without blocking executor threads:

```rust,ignore
use sole_writer::{QueueError, SoleWriter};

async fn push_event(writer: &SoleWriter<Vec<String>>, event: String) -> Result<usize, QueueError> {
    writer
        .write_async(move |events| {
            events.push(event);
            events.len()
        })?
        .await
}
```

### 5. Generic crash-safe durable journal (`default-features = false, features = ["durable"]`)

Add `durable` to the core engine (`sole_writer::durable::generic`) to attach a crash-safe `SOLEWQ01` message journal with idempotent receipts and automatic startup replay to **any** `SoleWriter<T>` resource (`redb`, LMDB, DuckDB, custom transactional file store, or in-memory state machine) — with zero SQLite, Tokio, or `sqlx` dependencies:

```toml
[dependencies]
sole-writer = { version = "0.4", default-features = false, features = ["durable"] }
```

Implement `DurableHandler` on the store. The writer owns the mutable store.
A cloned read pool lets producers check receipts while the writer is busy.

```rust,ignore
use sole_writer::{
    durable::generic::{ApplyError, BoxError, DurableHandler, DurableWriter, EntryMeta, ReceiptReader},
    WriterOptions,
};
use uuid::Uuid;

impl DurableHandler for MyStore {
    type Message = Request;
    const QUEUE: &'static str = "requests";

    fn encode(request: &Request) -> Result<Vec<u8>, BoxError> { request.encode() }
    fn decode(bytes: &[u8]) -> Result<Request, BoxError> { Request::decode(bytes) }

    fn receipt_reader(&self) -> impl ReceiptReader {
        let readers = self.readers.clone();
        move |id, queue: &str| readers.load_receipt(id, queue)
    }

    fn apply(&mut self, meta: EntryMeta<'_>, request: &Request) -> Result<(), ApplyError> {
        self.commit_request_and_receipt(meta, request)
    }

    fn reject(&mut self, meta: EntryMeta<'_>, code: &'static str) -> Result<(), ApplyError> {
        self.record_rejection(meta, code)
    }
}

let writer = DurableWriter::new("state/store.dat", my_store, WriterOptions::new(64))?;
let id = Uuid::new_v4();
let receipt = writer.submit(id, Request::Add(2))?;
let latest = writer.status(id)?;
let final_store = writer.shutdown()?;
```

Keep the queue name and encoding stable. Reusing an ID with different bytes
returns `SubmitError::Conflict`. A queued receipt confirms journaling. Check
`status` for the final result. Commit the effect and receipt together and roll
back fully before returning a retryable error. Ordinary `writer.ordinary().write(...)`
calls share the FIFO and bypass the journal. For separate adapters or a custom
shutdown hook, see `durable::generic::open`.

## Upgrading from 0.3

The journal format and receipt schema are unchanged. The split constructors
remain available. Use `OpenOptions::new` to get the default observer, or add
the new `observer` field to existing struct literals. Split constructors use
their explicit observer argument.

| 0.3 | 0.4 |
| --- | --- |
| `core::Command` | `core::QueueTask` |
| `send_command` / `send_command_async` | `send_task` / `send_task_async` |
| `WriteCommand` | `WriteMessage` |
| `durable::generic::DurableCommands` | `durable::generic::DurableCodec` |
| `durable::Commands` (both SQLite backends) | `durable::MessageCodec` |

## Write error semantics

The core (`QueueError`) and both SQLite backends (`WriteError` and `rusqlite::WriteError`) share the same operational error model (full details live in the rustdoc on `QueueError`, `WriteError`, `rusqlite::WriteError`, and `durable::SubmitError`):

- **`Unavailable`** — Rejected *before* admission (the write queue is full or shutdown has begun). Nothing ran; check `is_closed()` (on `SoleWriter`, `rusqlite::Database`, or `MutationSender`) to distinguish transient backpressure from shutdown, or return `503` / `429` with `Retry-After`.
- **`OutcomeUnknown`** — The write *was* admitted to the queue and will still run to completion on the sole writer, but the caller stopped waiting before a reply arrived (its wait in the queue exceeded `queue_wait`, default 2s, on blocking/`sqlx` calls, or the writer stopped before replying; `rusqlite::Database::write_async` has no built-in timer and relies on caller timeouts). It does **not** mean data was lost or corrupted — inspect state or retry with the same idempotency key (or enable `durable` for persisted operation receipts) rather than blindly repeating a non-idempotent write.
- **`Database(...)`** *(SQLite backends)* — SQLite returned an error; the transaction rolled back cleanly and the writer kept running (unless a non-busy `BEGIN IMMEDIATE` or underlying connection error stopped the writer fatally).

---

## Feature flags & dependency footprint

| Feature | Default | Purpose |
| --- | --- | --- |
| `sqlx-sqlite` | on | Async SQLite backend (`Database`, `ReadOnlyDatabase`, `MutationSender`, `Writer`, `transact`) on `sqlx` + `tokio` |
| `macros` | on | `#[sole_writer::write(conn, now)]` attribute macro (`sole-writer-macros`) for both async (`sqlx`) and sync (`rusqlite`) methods |
| `rusqlite` | off | Synchronous SQLite backend (`sole_writer::rusqlite`) linking system `libsqlite3` |
| `rusqlite-bundled` | off | `rusqlite` backend with bundled `libsqlite3` (no system SQLite dev package required) |
| `durable` | off | File-backed `SOLEWQ01` durable message journal (Unix-only) and idempotent receipts — works standalone on `core` (`durable::generic`), with `rusqlite` (`rusqlite::Database::open_durable`), or with `sqlx-sqlite` (`Database::open_durable`) |
| `test-support` | off | Deterministic write-fault injection seams (`fill_queue`, `hold`, `clock().pin(...)`, `fail_commit_after`, `abort_for_test`); enable only in `[dev-dependencies]` |

Measured dependency footprint (`cargo tree -p sole-writer ... -e normal,build`, excluding `sole-writer` itself):

| Feature configuration | Direct deps | Total deps (normal + build) |
| --- | ---: | ---: |
| `--no-default-features` (`core` only) | **0** | **0** |
| `--no-default-features --features durable` (`core` + generic durable) | **6** | **30** |
| `--no-default-features --features rusqlite` | **1** | **8** |
| `--no-default-features --features rusqlite-bundled` | **1** | **11** |
| `--no-default-features --features rusqlite-bundled,macros` | **2** | **16** |
| `--no-default-features --features rusqlite-bundled,macros,durable` | **8** | **43** |
| default (`sqlx-sqlite`, `macros`) | **9** | **110** |
| `--features durable` (default + `durable`) | **14** | **128** |
| `--all-features` | **15** | **132** |

---

## Testing & hardening

A sole-writer kernel sits on the critical path of data durability and availability, so `sole-writer` is verified across four layers — deterministic fault-injection tests, property-based tests, coverage-guided fuzzing, and mutation testing:

- **Zero-dependency `core` suite (`tests/core.rs`)**: strict FIFO ordering, full-queue `Unavailable` vs shutdown `is_closed()`, bounded `queue_wait` returning `OutcomeUnknown` while the admitted write still commits with `WriteOutcome::ReplyLost`, `try_write` / `try_write_at` rollback telemetry, pure-`std` `WriteFuture` wakeups and drop handling, `spawn_with_shutdown` hook ordering/errors/panics, abandoned `WriterHandle` non-blocking abort, fatal command shutdown, panic containment, observer active-guard barriers, and `test-support` fault seams.
- **Generic durable engine suite (`tests/durable_generic.rs`)**: zero-SQLite/zero-Tokio verification of `sole_writer::durable::generic` covering idempotency, conflicting payload rejection, crash-after-commit replay without double-applying, retry exhaustion + rejection receipts, transient receipt-read retry backoff, corrupt-receipt fail-closed shutdown, disk quota compaction, `ensure_rollback_safe`, and graceful/aborted handle shutdown.
- **Synchronous `rusqlite` & `rusqlite::durable` suites (`tests/rusqlite.rs`, `tests/rusqlite_durable.rs`)**: WAL + `synchronous = FULL` + `foreign_keys = ON`, concurrent multi-thread FIFO writes, full-queue vs shutdown `Unavailable`, bounded `queue_wait` + `ReplyLost`, domain & SQL error rollbacks keeping the writer alive, reader-drain WAL shutdown removing `-wal`, enforced read-only pool + isolated health pings under read saturation, `ReadOnlyDatabase`, all four `CheckpointMode` variants, `SQLITE_BUSY` resilience on `BEGIN IMMEDIATE`, pure-`std` `write_async`, `#[sole_writer::write]` macro integration (including multi-store atomic transactions and nested savepoints), full `rusqlite::Database::open_durable` recovery/retry/conflict tests, and **cross-backend `rusqlite` ↔ `sqlx` compatibility** on the same SQLite database and `.queues/` journal directory.
- **Async `sqlx-sqlite`, `durable`, & `macros` suites**: admission & backpressure, clean WAL/Litestream shutdown, read-only isolation & health probes, `durable` journal hardening (`O_NOFOLLOW` symlink rejection, `0o600`/`0o700` mode checks, SHA-256 digest & RFC 3339 timestamp pinning, crash-after-commit replay, disk quota compaction, corrupt-receipt fail-closed shutdown), and proc-macro parser/expander hygiene.
- **Property-based tests (`proptest`, 4 suites)**:
  - `properties_core` — multi-thread FIFO linearizability, bounded backpressure, and `try_write` rollback invariants on pure-`std` `SoleWriter`.
  - `properties_rusqlite` — concurrent `rusqlite` linearizability, idempotent retries, atomic rollback, and durable restart replay across arbitrary command sequences.
  - `properties` — concurrent `sqlx-sqlite` linearizability, idempotency, atomic rollback, and durable restart replay across arbitrary command sequences.
  - `durable::journal::tests::proptest_` — `SOLEWQ01` journal record encoding/decoding under random payloads, tail truncations, and single-bit corruptions.
- **Coverage-guided fuzzing (`cargo-fuzz` / libFuzzer)**: `durable_journal` fuzz target hammering the `SOLEWQ01` frame decoder and recovery replay against arbitrary byte streams.
- **Mutation testing (`cargo-mutants`)**: mutation campaigns over `src/` and `macros/src/` (`.cargo/mutants.toml`) verifying guards, boundary checks, rollback paths, and error branches.

A reproducible Nix flake (`flake.nix`) and `justfile` are included so anyone can run every check locally:

| Command | What it runs |
| --- | --- |
| `nix develop -c just check` | Zero-dep check (`--no-default-features`), `cargo fmt --check`, `clippy -D warnings`, `rustdoc -D warnings`, and all unit + integration + doc + macro + property tests across the full feature matrix |
| `nix develop -c just proptest 256` | All 4 `proptest` suites (`properties_core`, `properties_rusqlite` with `durable`, `properties`, and durable journal framing) |
| `nix develop .#fuzz -c just fuzz-check` | Verifies the `durable_journal` libFuzzer target builds under `--cfg fuzzing` |
| `nix develop .#fuzz -c just fuzz 30` | Runs libFuzzer on the `SOLEWQ01` durable journal codec |
| `nix develop -c just mutants` | Runs `cargo-mutants` mutation testing over `src/` and `macros/src/` |

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
