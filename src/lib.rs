//! Zero-dependency sole-writer kernel for Rust with bounded admission, FIFO serialization,
//! and optional SQLite backends (`sqlx-sqlite` + `tokio`, and `rusqlite`).
//!
//! # Architecture
//!
//! At the center is [`SoleWriter`] (always available under `default-features = false`, pure
//! `std`, zero external crates): one dedicated OS thread owns a mutable resource `T` and applies
//! admitted messages one at a time in strict FIFO order behind a bounded queue.
//!
//! Start with [`TypedWriter::new`] and [`WriteHandler`] for typed writes.
//! For SQLite, use `ManagedDatabase::new(options, store)` in the backend module.
//! With `durable`, `durable::generic::DurableWriter` adds typed journal submissions.
//!
//! Use [`core`] directly for any single-writer or `!Sync` resource:
//! - In-memory state machines, ledgers, or caches with bounded backpressure and graceful drain.
//! - Append-only files or NDJSON audit logs that flush and `sync_all()` on shutdown.
//! - Single-writer embedded stores (`redb`, LMDB/`heed`, DuckDB) or thread-affine `!Sync`
//!   handles (serial ports, single protocol sockets, FFI contexts).
//! - Any async runtime via the zero-dependency [`SoleWriter::write_async`] future (no Tokio
//!   required).
//!
//! # SQLite backends & feature flags
//!
//! - **`default` (`sqlx-sqlite`, `macros`)** — Async SQLite backend (`Database`,
//!   `ReadOnlyDatabase`, `MutationSender`, `Writer`, `transact`) on `sqlx` + `tokio`, plus the
//!   `#[sole_writer::write]` attribute macro.
//! - **`rusqlite` / `rusqlite-bundled`** — Synchronous SQLite backend (`sole_writer::rusqlite`)
//!   built directly on [`SoleWriter`] with WAL + `synchronous = FULL` + `foreign_keys = ON`,
//!   a pure-`std` read-only pool, dedicated health connection, reader-draining WAL shutdown, and
//!   zero-dependency `write_async`. Works with `#[sole_writer::write]` when `macros` is also
//!   enabled, and with `rusqlite::Database::open_durable` when `durable` is enabled.
//! - **`macros`** — `#[sole_writer::write(conn, now)]` attribute macro for both async (`sqlx`)
//!   and sync (`rusqlite`) methods.
//! - **`durable`** — File-backed `SOLEWQ01` command journal with idempotent replay and receipts.
//!   Works across all three layers: standalone on any [`SoleWriter<T>`] via `durable::generic`
//!   (no SQLite/Tokio/sqlx required), with `rusqlite::Database::open_durable`, and with
//!   `Database::open_durable` on `sqlx-sqlite` (wire-compatible on disk across both SQLite
//!   backends).
//! - **`test-support`** — Deterministic write-fault injection seams (`fill_queue`, `hold`,
//!   `clock().pin(...)`, `fail_commit_after`, `abort_for_test`); enable in `[dev-dependencies]`
//!   only.
//!
//! # Quick example (zero-dependency core)
//!
//! ```
//! use sole_writer::{SoleWriter, WriterOptions};
//!
//! let (writer, handle) = SoleWriter::spawn(Vec::<String>::new(), WriterOptions::new(32))?;
//!
//! // Cheaply cloneable admission handles serialize writes in FIFO order.
//! let w2 = writer.clone();
//! let len1 = writer.write(|log| {
//!     log.push("first".into());
//!     log.len()
//! })?;
//! let len2 = w2.write(|log| {
//!     log.push("second".into());
//!     log.len()
//! })?;
//! assert_eq!((len1, len2), (1, 2));
//!
//! // Graceful shutdown drains all admitted writes and returns the owned resource.
//! let log = handle.shutdown()?;
//! assert_eq!(log, vec!["first", "second"]);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::{path::PathBuf, sync::Arc, time::Duration};

#[cfg(feature = "sqlx-sqlite")]
use std::{
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

#[cfg(feature = "sqlx-sqlite")]
use anyhow::{ensure, Result};
#[cfg(feature = "sqlx-sqlite")]
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    Connection, SqliteConnection, SqlitePool,
};
#[cfg(feature = "sqlx-sqlite")]
use tokio::sync::mpsc;
#[cfg(feature = "sqlx-sqlite")]
use tokio_util::sync::CancellationToken;

#[cfg(feature = "sqlx-sqlite")]
mod managed;
#[cfg(feature = "sqlx-sqlite")]
pub use managed::{ManagedDatabase, SqliteMessage, SqliteStore};

pub mod core;
#[cfg(feature = "rusqlite")]
pub mod rusqlite;

#[cfg(feature = "durable")]
pub mod durable;
#[cfg(feature = "sqlx-sqlite")]
mod store;
#[cfg(feature = "sqlx-sqlite")]
mod writer;

pub use core::{
    QueueError, ShutdownError, SoleWriter, SpawnError, TypedWriter, WriteContext, WriteFuture,
    WriteHandler, WriterHandle, WriterOptions,
};

#[cfg(feature = "macros")]
pub use sole_writer_macros::write;
#[cfg(feature = "sqlx-sqlite")]
pub use store::{Applied, WriteMessage};
#[cfg(feature = "sqlx-sqlite")]
pub use writer::{transact, Writer, WriterContext};

#[cfg(all(feature = "sqlx-sqlite", not(any(test, feature = "test-support"))))]
pub use store::MutationSender;
#[cfg(all(feature = "sqlx-sqlite", not(any(test, feature = "test-support"))))]
use writer::WriterClock;

// The write-fault seams this kernel owns are callers' fault-injection vocabulary:
// `MutationSender::{hold, fill_queue, fail_commit_after, execute, clock}`, `WriterClock::pin` and
// `Writer::abort_for_test`. A `cfg(test)` seam is invisible to another crate's tests, so each one
// carries `cfg(any(test, feature = "test-support"))` instead, and the queue, its held places and
// the writer's clock become reachable under the same predicate. Only a dev-dependency enables the
// feature, which resolver 2 keeps out of `cargo build`, so no release binary carries fault
// injection.
#[cfg(all(feature = "sqlx-sqlite", any(test, feature = "test-support")))]
pub use store::{FullQueue, MutationSender};
#[cfg(all(feature = "sqlx-sqlite", any(test, feature = "test-support")))]
pub use writer::WriterClock;

#[cfg(all(test, feature = "sqlx-sqlite"))]
#[path = "../tests/internal/mod.rs"]
mod tests;

/// Parse a stored text value into `T`, mapping parse failures to `sqlx::Error::Decode`.
#[cfg(feature = "sqlx-sqlite")]
pub fn decode<T: std::str::FromStr>(value: &str) -> Result<T, sqlx::Error>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    value
        .parse()
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))
}

/// Whether SQLite refused a statement because another connection held a lock it needed:
/// `SQLITE_BUSY` or `SQLITE_LOCKED`, including their extended codes.
#[cfg(feature = "sqlx-sqlite")]
pub fn is_sqlite_busy(error: &sqlx::Error) -> bool {
    const SQLITE_BUSY: i32 = 5;
    const SQLITE_LOCKED: i32 = 6;
    let sqlx::Error::Database(error) = error else {
        return false;
    };
    error
        .code()
        .and_then(|code| code.parse::<i32>().ok())
        .is_some_and(|code| matches!(code & 0xff, SQLITE_BUSY | SQLITE_LOCKED))
}

/// SQLite WAL checkpoint mode for SQLite backends' `checkpoint` operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointMode {
    /// Checkpoint as many frames as possible without waiting for readers or writers.
    Passive,
    /// Wait for writers and readers, then checkpoint all frames.
    Full,
    /// Like [`Self::Full`], and wait for readers so the next writer restarts the WAL from frame 0.
    Restart,
    /// Like [`Self::Restart`], and truncate the WAL file to zero bytes.
    Truncate,
}

impl CheckpointMode {
    #[cfg(any(feature = "sqlx-sqlite", feature = "rusqlite"))]
    #[allow(dead_code)]
    pub(crate) const fn pragma_sql(self) -> &'static str {
        match self {
            Self::Passive => "PRAGMA wal_checkpoint(PASSIVE)",
            Self::Full => "PRAGMA wal_checkpoint(FULL)",
            Self::Restart => "PRAGMA wal_checkpoint(RESTART)",
            Self::Truncate => "PRAGMA wal_checkpoint(TRUNCATE)",
        }
    }
}

/// Raw row returned by SQLite's `PRAGMA wal_checkpoint(...)`: `(busy, log, checkpointed)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalCheckpoint {
    /// `0` if the checkpoint completed without being blocked, `1` if blocked by another connection.
    pub busy: i64,
    /// Total number of frames in the WAL file (`-1` if the database is not in WAL mode).
    pub log_frames: i64,
    /// Total number of checkpointed frames in the WAL file (`-1` if not in WAL mode).
    pub checkpointed_frames: i64,
}

/// How an admitted or rejected write ended, for [`WriterObserver`] telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    Committed,
    RolledBack,
    Failed,
    Rejected,
    ReplyLost,
}

impl WriteOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Committed => "committed",
            Self::RolledBack => "rolled_back",
            Self::Failed => "failed",
            Self::Rejected => "rejected",
            Self::ReplyLost => "reply_lost",
        }
    }
}

/// Telemetry hook for the sole writer's queue and transaction outcomes.
///
/// Implement this on an application's metrics registry to record active writes, outcomes, and
/// write durations without coupling the writer kernel to a specific metrics schema.
pub trait WriterObserver: Send + Sync + 'static {
    fn on_admitted(&self) {}
    fn on_active_done(&self) {}
    fn on_outcome(&self, _outcome: WriteOutcome) {}
    fn on_duration(&self, _elapsed: Duration) {}
}

/// Default no-op [`WriterObserver`] when write telemetry is not needed.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopObserver;

impl WriterObserver for NoopObserver {}

/// How long the writer waits for a write lock another connection holds, such as a Litestream
/// checkpoint, before the write fails.
pub const DEFAULT_LOCK_WAIT: Duration = Duration::from_secs(5);
/// How long a readiness probe waits for its connection, which only concurrent probes share.
pub const DEFAULT_HEALTH_WAIT: Duration = Duration::from_secs(2);
/// Default bound on a caller's wait for the writer's turn before reporting `OutcomeUnknown`.
pub const DEFAULT_QUEUE_WAIT: Duration = Duration::from_secs(2);
/// Default size of the read-only pool.
pub const DEFAULT_READER_MAX_CONNECTIONS: u32 = 4;

/// Configuration for opening a SQLite database.
#[derive(Clone)]
pub struct OpenOptions {
    /// Observer for managed startup. Split constructors take an explicit observer.
    pub observer: Arc<dyn WriterObserver>,
    pub path: PathBuf,
    pub capacity: usize,
    pub reader_max_connections: u32,
    pub lock_wait: Duration,
    pub health_wait: Duration,
    pub queue_wait: Duration,
}

impl std::fmt::Debug for OpenOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenOptions")
            .field("path", &self.path)
            .field("capacity", &self.capacity)
            .field("reader_max_connections", &self.reader_max_connections)
            .field("lock_wait", &self.lock_wait)
            .field("health_wait", &self.health_wait)
            .field("queue_wait", &self.queue_wait)
            .finish_non_exhaustive()
    }
}

impl OpenOptions {
    /// Set telemetry for managed startup. Defaults to [`NoopObserver`].
    pub fn observer(mut self, observer: Arc<dyn WriterObserver>) -> Self {
        self.observer = observer;
        self
    }

    pub fn new(path: impl Into<PathBuf>, capacity: usize) -> Self {
        Self {
            observer: Arc::new(NoopObserver),
            path: path.into(),
            capacity,
            reader_max_connections: DEFAULT_READER_MAX_CONNECTIONS,
            lock_wait: DEFAULT_LOCK_WAIT,
            health_wait: DEFAULT_HEALTH_WAIT,
            queue_wait: DEFAULT_QUEUE_WAIT,
        }
    }

    pub fn reader_max_connections(mut self, max: u32) -> Self {
        self.reader_max_connections = max;
        self
    }

    pub fn lock_wait(mut self, wait: Duration) -> Self {
        self.lock_wait = wait;
        self
    }

    pub fn health_wait(mut self, wait: Duration) -> Self {
        self.health_wait = wait;
        self
    }

    pub fn queue_wait(mut self, wait: Duration) -> Self {
        self.queue_wait = wait;
        self
    }
}

/// Handed to HTTP handlers and domain stores. Cloneable. Reads use the
/// read-only pool; writes are admitted to the sole writer's queue.
///
/// # Example
///
/// ```no_run
/// # async fn example() -> anyhow::Result<()> {
/// use std::sync::Arc;
/// use sole_writer::{Database, NoopObserver, OpenOptions, WriteError};
/// use tokio_util::sync::CancellationToken;
///
/// let (db, writer) = Database::open(
///     OpenOptions::new("state/app.sqlite3", 64),
///     async |conn| {
///         sqlx::query("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
///             .execute(&mut *conn)
///             .await?;
///         Ok(())
///     },
///     Arc::new(NoopObserver),
/// )
/// .await?;
///
/// let shutdown = CancellationToken::new();
/// let writer_task = tokio::spawn(writer.run(shutdown.clone()));
///
/// // Writes serialize in FIFO order inside `BEGIN IMMEDIATE` transactions.
/// db.write::<(), WriteError, _>(|conn, _now| {
///     Box::pin(async move {
///         sqlx::query("INSERT INTO items(label) VALUES (?)")
///             .bind("hull-1")
///             .execute(&mut *conn)
///             .await?;
///         Ok(())
///     })
/// })
/// .await?;
///
/// // Reads run concurrently against the enforced read-only pool (`query_only = ON`).
/// let count: i64 = sqlx::query_scalar("SELECT count(*) FROM items")
///     .fetch_one(db.readers())
///     .await?;
/// assert_eq!(count, 1);
///
/// shutdown.cancel();
/// writer_task.await??;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "sqlx-sqlite")]
#[derive(Clone)]
pub struct Database {
    readers: SqlitePool,
    /// One read connection of its own for readiness, so a saturated read pool never delays
    /// `/ready` or `/metrics`.
    health: SqlitePool,
    mutations: MutationSender,
    ready: Arc<AtomicBool>,
}

/// A strictly read-only SQLite handle (`read_only(true)` and `PRAGMA query_only = ON`), with a
/// dedicated health connection for readiness probes.
#[cfg(feature = "sqlx-sqlite")]
#[derive(Clone)]
pub struct ReadOnlyDatabase {
    readers: SqlitePool,
    health: SqlitePool,
    ready: Arc<AtomicBool>,
}

/// Queue, admission, or storage failures returned by the sole writer.
///
/// The key operational distinction is between [`WriteError::Unavailable`] (nothing ran;
/// safe to retry) and [`WriteError::OutcomeUnknown`] (the command was admitted and still
/// runs to completion on the writer, but the caller stopped waiting before a reply arrived).
#[cfg(feature = "sqlx-sqlite")]
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// Rejected *before* admission because the write queue is full or shutdown has begun.
    ///
    /// Nothing ran and no database state changed. Safe to retry immediately (or map to
    /// HTTP `503` / `429` with `Retry-After`).
    #[error("write queue unavailable")]
    Unavailable,
    /// The write *was* admitted to the queue and will still run to completion on the sole
    /// writer, but the caller stopped waiting before a reply arrived — either because its
    /// queue wait exceeded [`OpenOptions::queue_wait`] (default 2s) or the reply channel
    /// closed.
    ///
    /// This does **not** mean data was lost or corrupted; it means the caller does not know
    /// yet whether the transaction committed. Inspect state or retry with an idempotent key
    /// (or enable the `durable` feature for persisted operation receipts) rather than blindly
    /// repeating a non-idempotent write.
    #[error("write outcome unknown")]
    OutcomeUnknown,
    /// SQLite returned an error; the transaction rolled back cleanly and the writer kept
    /// running for subsequent commands.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// The command broke an invariant its caller must uphold, so it wrote nothing. Like a
    /// failed transaction, it is a server fault, not a request the caller can correct.
    #[error("invariant violated: {0}")]
    Invariant(&'static str),
}

#[cfg(feature = "sqlx-sqlite")]
async fn open_read_pools(
    path: &Path,
    reader_max_connections: u32,
    lock_wait: Duration,
    health_wait: Duration,
) -> Result<(SqlitePool, SqlitePool)> {
    // Readers cannot write: read-only open flags *and* a query_only pragma.
    let reader = SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .pragma("query_only", "ON")
        .busy_timeout(lock_wait);
    let readers = SqlitePoolOptions::new()
        .max_connections(reader_max_connections)
        .connect_with(reader.clone())
        .await?;
    let health = SqlitePoolOptions::new()
        .max_connections(1)
        .acquire_timeout(health_wait)
        .connect_with(reader)
        .await?;
    Ok((readers, health))
}

#[cfg(feature = "sqlx-sqlite")]
impl ReadOnlyDatabase {
    /// Open an existing SQLite database strictly read-only (`read_only(true)` + `query_only=ON`).
    pub async fn open(path: &Path, reader_max_connections: u32) -> Result<Self> {
        ensure!(
            reader_max_connections > 0,
            "the read-only pool needs at least one connection"
        );
        let (readers, health) = open_read_pools(
            path,
            reader_max_connections,
            DEFAULT_LOCK_WAIT,
            DEFAULT_HEALTH_WAIT,
        )
        .await?;
        Ok(Self {
            readers,
            health,
            ready: Arc::new(AtomicBool::new(true)),
        })
    }

    pub fn readers(&self) -> &SqlitePool {
        &self.readers
    }

    pub async fn ping(&self) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT 1").execute(&self.health).await?;
        Ok(())
    }

    pub fn stop_readiness(&self) {
        self.ready.store(false, Ordering::Release);
    }

    pub async fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && self.ping().await.is_ok()
    }

    pub async fn close(&self) {
        self.ready.store(false, Ordering::Release);
        self.readers.close().await;
        self.health.close().await;
    }
}

#[cfg(feature = "sqlx-sqlite")]
async fn open_writable_connection(
    options: &OpenOptions,
    migrate: impl AsyncFnOnce(&mut SqliteConnection) -> Result<()>,
) -> Result<(SqliteConnection, SqlitePool, SqlitePool)> {
    ensure!(
        options.capacity > 0,
        "the write queue needs room for at least one write"
    );
    ensure!(
        options.reader_max_connections > 0,
        "the read-only pool needs at least one connection"
    );
    // A bare file name's parent is empty, which `create_dir_all` accepts as already there.
    if let Some(parent) = options.path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    // The one connection in the process allowed to write. WAL lets the
    // readers and the writer get along; FULL sync means a 200 OK on a
    // write means the bytes are down.
    let mut connection = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&options.path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(options.lock_wait),
    )
    .await?;
    migrate(&mut connection).await?;

    let (readers, health) = open_read_pools(
        &options.path,
        options.reader_max_connections,
        options.lock_wait,
        options.health_wait,
    )
    .await?;
    Ok((connection, readers, health))
}

#[cfg(feature = "sqlx-sqlite")]
impl Database {
    /// Open the database at `options.path`, run `migrate` on the writable connection, and start
    /// the sole writer without a durable journal.
    pub async fn open(
        options: OpenOptions,
        migrate: impl AsyncFnOnce(&mut SqliteConnection) -> Result<()>,
        observer: Arc<dyn WriterObserver>,
    ) -> Result<(Self, Writer)> {
        let (connection, readers, health) = open_writable_connection(&options, migrate).await?;
        let ready = Arc::new(AtomicBool::new(true));
        let admission = CancellationToken::new();
        let (queue, admitted) = mpsc::channel(options.capacity);
        let clock = WriterClock::default();
        let mutations = MutationSender::new(
            queue,
            admission.clone(),
            observer.clone(),
            options.queue_wait,
            #[cfg(feature = "durable")]
            None,
        )
        .with_clock(clock.clone());
        let writer = Writer::start(
            connection,
            writer::ReadPools {
                readers: readers.clone(),
                health: health.clone(),
            },
            writer::Inbox {
                receiver: admitted,
                #[cfg(feature = "durable")]
                durable: None,
            },
            observer,
            admission,
            ready.clone(),
            clock,
        );
        Ok((
            Self {
                mutations,
                readers,
                health,
                ready,
            },
            writer,
        ))
    }

    /// Open the database at `options.path`, run `migrate`, replay any journaled commands through
    /// `commands`, and start the sole writer and durable append owner.
    #[cfg(feature = "durable")]
    pub async fn open_durable(
        options: OpenOptions,
        migrate: impl AsyncFnOnce(&mut SqliteConnection) -> Result<()>,
        observer: Arc<dyn WriterObserver>,
        commands: Arc<dyn durable::MessageCodec>,
    ) -> Result<(Self, Writer)> {
        let (connection, readers, health) = open_writable_connection(&options, migrate).await?;
        let ready = Arc::new(AtomicBool::new(true));
        let admission = CancellationToken::new();
        let (queue, admitted) = mpsc::channel(options.capacity);
        let (durable_producer, appender, recovery) = durable::open(
            &options.path,
            options.capacity,
            queue.clone(),
            admission.clone(),
            readers.clone(),
            observer.clone(),
            commands,
        )
        .await?;
        let clock = WriterClock::default();
        // Domains read the writer's clock through the admission end they already hold, and
        // tests pin it there.
        let mutations = MutationSender::new(
            queue,
            admission.clone(),
            observer.clone(),
            options.queue_wait,
            Some(durable_producer.clone()),
        )
        .with_clock(clock.clone());
        let writer = Writer::start(
            connection,
            writer::ReadPools {
                readers: readers.clone(),
                health: health.clone(),
            },
            writer::Inbox {
                receiver: admitted,
                durable: Some(writer::DurableInbox {
                    producer: durable_producer,
                    appender,
                    recovery,
                }),
            },
            observer,
            admission,
            ready.clone(),
            clock,
        );
        Ok((
            Self {
                mutations,
                readers,
                health,
                ready,
            },
            writer,
        ))
    }

    /// The read-only pool, for domain stores' named reads.
    pub fn readers(&self) -> &SqlitePool {
        &self.readers
    }

    /// The admission end of the write queue, for domain stores' typed commands.
    pub fn mutations(&self) -> &MutationSender {
        &self.mutations
    }

    /// Admit a transactional write closure directly to the sole writer.
    ///
    /// With the default `macros` feature enabled, prefer `#[sole_writer::write(conn, now)]`
    /// on your async methods to avoid spelling `Box::pin(async move { ... })`.
    pub async fn write<T, E, F>(&self, apply: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<WriteError> + Send + 'static,
        F: for<'c> FnOnce(
                &'c mut SqliteConnection,
                time::OffsetDateTime,
            ) -> futures::future::BoxFuture<'c, Result<T, E>>
            + Send
            + 'static,
    {
        self.mutations.write(apply).await
    }

    /// Run `PRAGMA wal_checkpoint(...)` on the sole writer's connection outside any transaction.
    ///
    /// Because write commands execute inside `BEGIN IMMEDIATE` transactions, `PRAGMA wal_checkpoint`
    /// cannot run inside [`Self::write`]. This serializes the checkpoint on the writer queue between
    /// transactions without emitting transaction outcome or duration telemetry to [`WriterObserver`].
    pub async fn checkpoint(&self, mode: CheckpointMode) -> Result<WalCheckpoint, WriteError> {
        self.mutations.checkpoint(mode).await
    }

    /// Readiness ping on the readiness connection, which no request shares.
    pub async fn ping(&self) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT 1").execute(&self.health).await?;
        Ok(())
    }

    pub fn stop_readiness(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// Ready unless shutdown has begun or the read pool is broken. A full
    /// write queue is backpressure, not unreadiness, so it never factors in.
    pub async fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && self.ping().await.is_ok()
    }
}
