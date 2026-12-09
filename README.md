# sole-writer

A hardened SQLite sole-writer kernel for Rust (`sqlx` + `tokio`):

- **One writer task** owns the single writable SQLite WAL connection (`synchronous = FULL`), applying typed `WriteCommand`s one at a time in admission order inside transactions managed by `transact`.
- **Bounded admission** rejects writes immediately (`WriteError::Unavailable`) when the queue is full or shutting down, and bounds caller queue wait (`WriteError::OutcomeUnknown`) without cancelling already-admitted writes.
- **Enforced read-only pool** (`read_only(true)` + `PRAGMA query_only = ON`) plus a dedicated 1-connection health pool so saturated readers never block readiness probes.
- **Clean WAL / Litestream shutdown ordering**: closes admission, drains all admitted writes, closes read pools first, and closes the writable connection last so SQLite checkpoints cleanly.
- **`ReadOnlyDatabase`** handle for strictly read-only services sharing the same enforced read pool and dedicated health connection.
- **Opt-in `durable` feature** (`features = ["durable"]`): file-backed append-only command journal (`O_NOFOLLOW`, `0o600`/`0o700` permissions, SHA-256 header and payload checksums, idempotent replay via `write_operation_receipts`).
- **Opt-in `test-support` feature** (dev-dependency only): deterministic write-fault injection (`hold`, `fill_queue`, `fail_commit_after`, `execute`, `WriterClock::pin`, `Writer::abort_for_test`).

## Installation

```toml
[dependencies]
sole-writer = "0.2"

# Optional: file-backed durable command journal + persisted receipts
# sole-writer = { version = "0.2", features = ["durable"] }

# Optional: omit the #[sole_writer::write] proc-macro crate
# sole-writer = { version = "0.2", default-features = false }

[dev-dependencies]
# Optional: deterministic write-fault injection seams for integration tests
sole-writer = { version = "0.2", features = ["test-support"] }
```

## Recommended layout: separate SQL (`store.rs`) from writer wiring (`db.rs`)

Keep SQL queries, sole-writer plumbing, and application handlers in separate layers:

1. **`store.rs`** holds **all SQL queries** (reads on `&SqlitePool`, writes on `&mut SqliteConnection`) — zero `sole-writer`, channel, or transaction-queue code.
2. **`db.rs`** **wires `sole_writer::Database` and your stores together** — annotates async write methods with `#[sole_writer::write(conn, now)]` (or `#[sole_writer::write(conn)]`), with zero SQL and no channel or transaction boilerplate.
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

Put `#[sole_writer::write(conn, now)]` (or `#[sole_writer::write(conn)]`) right above any async method to route it through `self.db` inside a sole-writer transaction — no `Mutation` enum, no `WriteCommand` impl, no `oneshot`, no `transact(...)`, no manual `.clone()` on store fields:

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

impl AppDb {
    pub fn new(db: Database, items: ItemStore) -> Self {
        Self { db, items }
    }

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
- Prefer an explicit command enum per domain (or `default-features = false` without proc-macros)? Implement `WriteCommand` directly and dispatch via `db.mutations().send(...)` + `transact(...)`, or call `db.write(...)`.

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
//   let new_item = NewItem {
//       idempotency_key: "req-42".into(),
//       label: "hull-1".into(),
//       priority: 1,
//       notes: Some("initial drydock".into()),
//   };
//   let item = app_db.create_item(new_item).await?;
//   app_db.rename_item(item.id, "hull-1a".into()).await?;
//   let items = app_db.list_items().await?;

// On shutdown: cancel `shutdown` and await `writer.run(shutdown)` so admitted
// writes drain and read pools close before the writable connection checkpoints.
writer.run(shutdown).await?;
```

### 4. Idempotent retries on `Unavailable` / `OutcomeUnknown`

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

## Write error semantics

Every write returns `WriteError` for queue or storage failures (full details also live in the rustdoc on `WriteError` and `durable::SubmitError`):

- **`WriteError::Unavailable`** — Rejected *before* admission (the write queue is full or the server is shutting down). Nothing ran; safe to retry immediately or return `503` / `429` with `Retry-After`.
- **`WriteError::OutcomeUnknown`** — The write *was* admitted to the queue and will still run to completion on the sole writer, but the caller stopped waiting before a reply arrived (its wait in the queue exceeded `OpenOptions::queue_wait`, default 2s, or the reply channel closed). It does **not** mean data was lost or corrupted — it means the caller does not know yet whether it committed, so inspect state or retry with the same idempotency key (or enable `durable` for persisted operation receipts) rather than blindly repeating a non-idempotent write.
- **`WriteError::Database(sqlx::Error)`** — SQLite returned an error; the transaction rolled back cleanly and the writer kept running.

## Feature flags

| Feature | Default | Purpose |
| --- | --- | --- |
| `macros` | on | `#[sole_writer::write(conn, now)]` attribute macro (`sole-writer-macros`) |
| `durable` | off | File-backed durable command journal and idempotent receipts (`write_operation_receipts`) |
| `test-support` | off | Write-fault injection seams for integration tests (enable only in `[dev-dependencies]`) |

## Testing & hardening

A SQLite write kernel sits on the critical path of data durability and availability, so `sole-writer` is verified across four layers — deterministic fault-injection tests, property-based tests, coverage-guided fuzzing, and mutation testing:

- **Deterministic concurrency & fault-injection suite (`59` tests with `--all-features`)**:
  - **Admission & backpressure**: strict FIFO write ordering, immediate `WriteError::Unavailable` rejection on full queues or shutdown, bounded caller `queue_wait` returning `WriteError::OutcomeUnknown` *without* interrupting already-running or already-admitted transactions, and lost caller reply channels still committing cleanly.
  - **Shutdown & WAL/Litestream checkpoint safety**: drains every accepted write, closes reader and health pools before the writable connection, and asserts the SQLite `-wal` file is cleanly removed after shutdown; abandoning/dropping `Writer` aborts and rolls back in-flight work.
  - **Read-only isolation & health checks**: enforces `read_only(true)` + `PRAGMA query_only = ON` (rejecting writes on reader pools) and verifies readiness probes still respond promptly while every connection in the read pool is saturated.
  - **Durable journal hardening (`features = ["durable"]`)**: `O_NOFOLLOW` symlink rejection, private `0o600`/`0o700` file-mode checks, golden SHA-256 digest & RFC 3339 timestamp pinning, crash-after-commit-before-compaction replay without double-applying, disk quota compaction, transient receipt-read retry backoff, corrupt-receipt fail-closed shutdown, and rollback-safety guards.
  - **Proc-macro & store ergonomics (`features = ["macros"]`)**: parser/expander diagnostics, `self.<field>` auto-hoisting deduplication, nested-item hygiene, pinned writer clocks, full-object idempotent creates, single-field updates, and multi-store atomic rollbacks.
- **Property-based tests (`proptest`, 3 suites × 128 cases)**:
  - Concurrent linearizability across parallel tasks with idempotent keys and multi-statement atomic rollback.
  - Durable queue idempotency, conflicting payload rejection, and crash/restart replay across arbitrary command sequences.
  - `SOLEWQ01` journal record encoding/decoding under random payloads, tail truncations, and single-bit corruptions.
- **Coverage-guided fuzzing (`cargo-fuzz` / libFuzzer)**:
  - `durable_journal` fuzz target hammering the `SOLEWQ01` frame decoder and recovery replay against arbitrary byte streams (`263,314` runs in 21s, `0` crashes, `344` edges, `724` features).
- **Mutation testing (`cargo-mutants`)**:
  - **155 / 155 viable mutants caught (100% kill rate)** across both `src/` and `macros/src/` (`81` unviable, `0` missed, `0` timeouts), ensuring every guard, boundary check, rollback path, and error branch is actively asserted by tests.

A reproducible Nix flake (`flake.nix`) and `justfile` are included so anyone can run every check locally:

| Command | What it runs | Verified result (`v0.2.2`) |
| --- | --- | --- |
| `nix develop -c just check` | `cargo fmt --check`, `clippy -D warnings` (all feature sets), unit + integration + macro + property tests across `--no-default-features`, default, `--features durable`, and `--all-features` | **59 / 59 tests passed** (`--all-features`), 0 warnings |
| `nix develop -c just proptest 128` | `proptest` suites: concurrent linearizability, idempotent retries, atomic rollback, durable crash/restart replay, and durable journal round-trip/truncation/bit-flip invariants | **3 suites × 128 cases passed** |
| `nix develop .#fuzz -c just fuzz-check` | Verifies the `durable_journal` libFuzzer target builds under `--cfg fuzzing` | Passed |
| `nix develop .#fuzz -c just fuzz 20` | Runs libFuzzer on the `SOLEWQ01` durable journal codec | **263,314 runs in 21s, 0 crashes** (`344` edges, `724` features) |
| `nix develop -c just mutants` | Runs `cargo-mutants` mutation testing over `src/` and `macros/src/` (`.cargo/mutants.toml`) | **155 / 155 viable mutants caught (100%)** (`81` unviable, `0` missed, `0` timeouts) |

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
