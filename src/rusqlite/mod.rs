//! Synchronous SQLite backend built on `rusqlite` and the zero-dependency [`crate::core`] engine.
//!
//! One dedicated OS thread owns the single writable [`::rusqlite::Connection`] (configured with
//! `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = FULL`, and `PRAGMA foreign_keys = ON`) and
//! executes admitted writes in strict FIFO order inside `BEGIN IMMEDIATE` transactions. Concurrent
//! reads use a bounded pure-`std` [`ReadPool`] opened strictly read-only (`SQLITE_OPEN_READ_ONLY`
//! and `PRAGMA query_only = ON`), with a dedicated single-connection health pool for readiness
//! probes. On [`Writer::shutdown`], admitted writes drain first, then both read pools close and
//! drain active checkouts before the writable connection closes so SQLite checkpoints and removes
//! `-wal`.
//!
//! With the `macros` feature enabled, `#[sole_writer::write(conn)]` and
//! `#[sole_writer::write(conn, now)]` work identically on synchronous methods targeting
//! [`Database`] or [`MutationSender`]. Async callers on any runtime can also await
//! [`Database::write_async`] / [`MutationSender::write_async`] without blocking their executor.
//! With the `durable` feature enabled, `Database::open_durable` adds a crash-safe `SOLEWQ01`
//! command journal with idempotent `write_operation_receipts` (wire-compatible on disk with the
//! `sqlx-sqlite` backend).
//!
//! # Examples
//!
//! ## Opening, writing, reading, and shutting down cleanly
//!
//! ```
//! use std::sync::Arc;
//! use sole_writer::{
//!     rusqlite::{Database, ReadOnlyDatabase, WriteError},
//!     NoopObserver, OpenOptions,
//! };
//!
//! let dir = tempfile::tempdir()?;
//! let path = dir.path().join("app.sqlite3");
//!
//! let (db, writer) = Database::open(
//!     OpenOptions::new(&path, 64),
//!     |conn| -> rusqlite::Result<()> {
//!         conn.execute_batch(
//!             "CREATE TABLE IF NOT EXISTS items (
//!                 id INTEGER PRIMARY KEY AUTOINCREMENT,
//!                 label TEXT NOT NULL UNIQUE
//!             );",
//!         )
//!     },
//!     Arc::new(NoopObserver),
//! )?;
//!
//! // Serialized `BEGIN IMMEDIATE` transaction on the sole writer thread.
//! let id: i64 = db.write::<_, WriteError, _>(|tx, _now| {
//!     tx.execute("INSERT INTO items(label) VALUES (?1)", ["hull-1"])?;
//!     Ok(tx.last_insert_rowid())
//! })?;
//! assert_eq!(id, 1);
//!
//! // Concurrent read against the enforced read-only pool (`query_only = ON`).
//! let label: String = db.read(|conn| {
//!     conn.query_row("SELECT label FROM items WHERE id = ?1", [id], |r| r.get(0))
//! })?;
//! assert_eq!(label, "hull-1");
//!
//! // Graceful shutdown drains admitted writes and closes readers before the writer
//! // so SQLite checkpoints and removes the `-wal` file.
//! writer.shutdown()?;
//!
//! // Read-only services can open the database without starting a writer thread.
//! let ro = ReadOnlyDatabase::open(&path, 2)?;
//! assert!(ro.is_ready());
//! let count: i64 = ro.read(|conn| conn.query_row("SELECT count(*) FROM items", [], |r| r.get(0)))?;
//! assert_eq!(count, 1);
//! ro.close();
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! ## Using `#[sole_writer::write]` on synchronous facade methods (`features = ["macros"]`)
//!
//! ```
//! # #[cfg(feature = "macros")]
//! # mod example {
//! use std::time::{SystemTime, UNIX_EPOCH};
//! use sole_writer::rusqlite::{Database, ReadError, WriteError};
//!
//! #[derive(Clone)]
//! pub struct AppDb {
//!     db: Database,
//! }
//!
//! impl AppDb {
//!     pub fn count_items(&self) -> Result<i64, ReadError> {
//!         self.db.read(|conn| conn.query_row("SELECT count(*) FROM items", [], |r| r.get(0)))
//!     }
//!
//!     #[sole_writer::write(conn, now)]
//!     pub fn insert_item(&self, label: String) -> Result<i64, WriteError> {
//!         let ts = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
//!         conn.execute(
//!             "INSERT INTO items(label, created_at) VALUES (?1, ?2)",
//!             rusqlite::params![label, ts],
//!         )?;
//!         Ok(conn.last_insert_rowid())
//!     }
//! }
//! # }
//! ```
//!
//! ## Calling `rusqlite` from an async runtime without blocking the executor
//!
//! ```
//! use sole_writer::rusqlite::{Database, WriteError};
//!
//! async fn insert_from_async(db: &Database, label: String) -> Result<i64, WriteError> {
//!     db.write_async(move |tx, _now| {
//!         tx.execute("INSERT INTO items(label) VALUES (?1)", [label])?;
//!         Ok(tx.last_insert_rowid())
//!     })
//!     .await
//! }
//! # let _ = insert_from_async;
//! ```

#[cfg(feature = "durable")]
pub mod durable;
mod error;
mod managed;
mod pool;
pub use managed::{ManagedDatabase, SqliteMessage, SqliteStore};

use std::{
    fmt,
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::SystemTime,
};

use crate::{
    core::{QueueTask, ReplySender, SoleWriter, WriteContext, WriterHandle, WriterOptions},
    CheckpointMode, OpenOptions, WalCheckpoint, WriteOutcome, WriterObserver, DEFAULT_HEALTH_WAIT,
    DEFAULT_LOCK_WAIT,
};

#[cfg(any(test, feature = "test-support"))]
use crate::core::ReplyReceiver;

#[cfg(any(test, feature = "test-support"))]
pub use crate::core::FullQueue;
pub use crate::core::{ShutdownError, WriterClock};
pub use error::{OpenError, ReadError, WriteError};
pub use pool::{ReadConnection, ReadPool};

/// Parse a stored text value into `T`, mapping parse failures to
/// [`::rusqlite::Error::FromSqlConversionFailure`].
pub fn decode<T: std::str::FromStr>(value: &str) -> Result<T, ::rusqlite::Error>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    value.parse().map_err(|error| {
        ::rusqlite::Error::FromSqlConversionFailure(
            0,
            ::rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

/// Whether SQLite refused a statement because another connection held a lock it needed:
/// `SQLITE_BUSY` or `SQLITE_LOCKED`, including their extended codes.
pub fn is_sqlite_busy(error: &::rusqlite::Error) -> bool {
    const SQLITE_BUSY: i32 = 5;
    const SQLITE_LOCKED: i32 = 6;
    let ::rusqlite::Error::SqliteFailure(err, _) = error else {
        return false;
    };
    matches!(
        err.code,
        ::rusqlite::ErrorCode::DatabaseBusy | ::rusqlite::ErrorCode::DatabaseLocked
    ) || matches!(err.extended_code & 0xff, SQLITE_BUSY | SQLITE_LOCKED)
}

/// Marks `ready = false` whenever the writer thread exits (graceful shutdown, fatal fault, or
/// panic unwind).
struct ReadyGuard(Arc<AtomicBool>);

impl Drop for ReadyGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub(crate) struct WriterState {
    pub(crate) connection: ::rusqlite::Connection,
    _ready_guard: ReadyGuard,
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fail_commit: Option<usize>,
}

/// Handed to application handlers and domain stores. Cheaply cloneable. Reads use the bounded
/// read-only pool; writes are admitted to the sole writer's FIFO queue.
#[derive(Clone)]
pub struct Database {
    readers: ReadPool,
    /// Dedicated single-connection read pool for readiness probes so a saturated `readers` pool
    /// never delays `ping()` or `is_ready()`.
    health: ReadPool,
    mutations: MutationSender,
    ready: Arc<AtomicBool>,
}

/// The admission end of the sole writer's queue. Cheaply cloneable.
#[derive(Clone)]
pub struct MutationSender {
    writer: SoleWriter<WriterState>,
    #[cfg(feature = "durable")]
    durable: Option<durable::Producer>,
}

/// A strictly read-only SQLite handle (`SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON`), with
/// a dedicated health connection for readiness probes.
#[derive(Clone)]
pub struct ReadOnlyDatabase {
    readers: ReadPool,
    health: ReadPool,
    ready: Arc<AtomicBool>,
}

enum WriterLifecycle {
    Standard(WriterHandle<()>),
    #[cfg(feature = "durable")]
    Durable(crate::durable::generic::DurableHandle<()>),
}

/// Owns the sole writer thread's graceful shutdown lifecycle. Exactly one exists per [`Database`].
///
/// Call [`Self::shutdown`] to close admission, drain every admitted write in FIFO order, close the
/// read pools, and close the writable connection (allowing SQLite to checkpoint and remove `-wal`).
/// Dropping `Writer` without calling `shutdown` marks readiness `false` and aborts the writer
/// non-blockingly.
pub struct Writer {
    handle: Option<WriterLifecycle>,
    ready: Arc<AtomicBool>,
}

fn open_sqlite_connections<E>(
    options: &OpenOptions,
    migrate: impl FnOnce(&mut ::rusqlite::Connection) -> Result<(), E>,
) -> Result<(::rusqlite::Connection, ReadPool, ReadPool), OpenError>
where
    E: Into<Box<dyn std::error::Error + Send + Sync + 'static>>,
{
    if options.capacity == 0 {
        return Err(OpenError::InvalidOption(
            "the write queue needs room for at least one write",
        ));
    }
    if options.reader_max_connections == 0 {
        return Err(OpenError::InvalidOption(
            "the read-only pool needs at least one connection",
        ));
    }
    if let Some(parent) = options.path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }

    let flags = ::rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
        .union(::rusqlite::OpenFlags::SQLITE_OPEN_CREATE)
        .union(::rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX);
    let mut connection = ::rusqlite::Connection::open_with_flags(&options.path, flags)?;
    connection.busy_timeout(options.lock_wait)?;
    let journal_mode: String =
        connection.query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0))?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        return Err(OpenError::InvalidOption(
            "database could not enable WAL journal mode",
        ));
    }
    connection.execute_batch("PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;")?;

    migrate(&mut connection).map_err(|err| OpenError::Migrate(err.into()))?;

    let readers = ReadPool::open(
        &options.path,
        options.reader_max_connections,
        options.lock_wait,
        options.lock_wait,
    )?;
    let health = ReadPool::open(&options.path, 1, options.lock_wait, options.health_wait)?;
    Ok((connection, readers, health))
}

fn close_sqlite_resources(
    state: WriterState,
    readers: &ReadPool,
    health: &ReadPool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
    let WriterState {
        connection,
        _ready_guard,
        ..
    } = state;
    drop(_ready_guard);
    // Close and drain read pools before closing the writable connection so SQLite sees
    // the writable connection as the last connection and checkpoints/removes `-wal`.
    readers.close_and_drain();
    health.close_and_drain();
    connection
        .close()
        .map_err(|(_, err)| Box::new(err) as Box<dyn std::error::Error + Send + Sync + 'static>)?;
    Ok(())
}

impl Database {
    /// Open the SQLite database at `options.path`, configure WAL + `synchronous = FULL` +
    /// `foreign_keys = ON`, run `migrate` on the writable connection, open the read-only pools,
    /// and start the sole writer thread.
    pub fn open<E>(
        options: OpenOptions,
        migrate: impl FnOnce(&mut ::rusqlite::Connection) -> Result<(), E>,
        observer: Arc<dyn WriterObserver>,
    ) -> Result<(Self, Writer), OpenError>
    where
        E: Into<Box<dyn std::error::Error + Send + Sync + 'static>>,
    {
        let (connection, readers, health) = open_sqlite_connections(&options, migrate)?;

        let ready = Arc::new(AtomicBool::new(true));
        let writer_readers = readers.clone();
        let writer_health = health.clone();

        let state = WriterState {
            connection,
            _ready_guard: ReadyGuard(Arc::clone(&ready)),
            #[cfg(any(test, feature = "test-support"))]
            fail_commit: None,
        };
        let writer_options = WriterOptions::new(options.capacity)
            .queue_wait(options.queue_wait)
            .observer(observer)
            .thread_name("sole-writer-sqlite");

        let (core_writer, handle) =
            SoleWriter::spawn_with_shutdown(state, writer_options, move |state| {
                close_sqlite_resources(state, &writer_readers, &writer_health)
            })?;

        let mutations = MutationSender {
            writer: core_writer,
            #[cfg(feature = "durable")]
            durable: None,
        };
        let db = Self {
            readers,
            health,
            mutations,
            ready: Arc::clone(&ready),
        };
        let writer = Writer {
            handle: Some(WriterLifecycle::Standard(handle)),
            ready,
        };
        Ok((db, writer))
    }

    /// Open the SQLite database at `options.path`, run `migrate`, replay any uncompacted durable
    /// journal entries through `commands`, and start both the sole writer and durable appender
    /// threads.
    #[cfg(feature = "durable")]
    pub fn open_durable<E>(
        options: OpenOptions,
        migrate: impl FnOnce(&mut ::rusqlite::Connection) -> Result<(), E>,
        observer: Arc<dyn WriterObserver>,
        commands: Arc<dyn durable::MessageCodec>,
    ) -> Result<(Self, Writer), OpenError>
    where
        E: Into<Box<dyn std::error::Error + Send + Sync + 'static>>,
    {
        let (connection, readers, health) = open_sqlite_connections(&options, migrate)?;

        let ready = Arc::new(AtomicBool::new(true));
        let writer_readers = readers.clone();
        let writer_health = health.clone();

        let state = WriterState {
            connection,
            _ready_guard: ReadyGuard(Arc::clone(&ready)),
            #[cfg(any(test, feature = "test-support"))]
            fail_commit: None,
        };
        let writer_options = WriterOptions::new(options.capacity)
            .queue_wait(options.queue_wait)
            .observer(observer)
            .thread_name("sole-writer-sqlite");

        let (core_writer, producer, handle) = crate::durable::generic::open(
            &options.path,
            state,
            writer_options,
            Arc::new(durable::ReadPoolReceiptReader(readers.clone())),
            Arc::new(durable::CommandsAdapter(commands)),
            Arc::new(durable::SqliteDurableExecutor),
            move |state| close_sqlite_resources(state, &writer_readers, &writer_health),
        )?;

        let mutations = MutationSender {
            writer: core_writer,
            durable: Some(producer),
        };
        let db = Self {
            readers,
            health,
            mutations,
            ready: Arc::clone(&ready),
        };
        let writer = Writer {
            handle: Some(WriterLifecycle::Durable(handle)),
            ready,
        };
        Ok((db, writer))
    }

    /// The bounded read-only connection pool.
    pub fn readers(&self) -> &ReadPool {
        &self.readers
    }

    /// Run a read-only query against a checked-out connection from [`Self::readers`].
    pub fn read<T>(
        &self,
        f: impl FnOnce(&::rusqlite::Connection) -> ::rusqlite::Result<T>,
    ) -> Result<T, ReadError> {
        self.readers.read(f)
    }

    /// Run a fallible read-only closure returning a custom error type against [`Self::readers`].
    pub fn try_read<T, E>(
        &self,
        f: impl FnOnce(&::rusqlite::Connection) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<ReadError>,
    {
        self.readers.try_read(f)
    }

    /// The admission end of the sole writer's queue.
    pub fn mutations(&self) -> &MutationSender {
        &self.mutations
    }

    /// Admit a transactional write closure to the sole writer and block until its reply arrives.
    ///
    /// Runs `apply` inside a `BEGIN IMMEDIATE` transaction, committing on `Ok` and rolling back on
    /// `Err`. With the `macros` feature enabled, prefer `#[sole_writer::write(conn, now)]` on
    /// synchronous methods.
    pub fn write<T, E, F>(&self, apply: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<WriteError> + Send + 'static,
        F: FnOnce(&mut ::rusqlite::Transaction<'_>, SystemTime) -> Result<T, E> + Send + 'static,
    {
        self.mutations.write(apply)
    }

    /// Admit a transactional write closure non-blockingly and await its result without blocking an
    /// async executor.
    ///
    /// Pure `std` `async fn` built on [`crate::core::WriteFuture`] (works on any async runtime).
    /// Admission happens on the first poll, and unlike blocking [`Self::write`], `write_async`
    /// does not enforce [`OpenOptions::queue_wait`] internally — wrap the future in your async
    /// runtime's timeout if desired. Dropping the future after first poll does not cancel the
    /// admitted transaction; the writer still runs it to completion and reports
    /// [`WriteOutcome::ReplyLost`].
    pub async fn write_async<T, E, F>(&self, apply: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<WriteError> + Send + 'static,
        F: FnOnce(&mut ::rusqlite::Transaction<'_>, SystemTime) -> Result<T, E> + Send + 'static,
    {
        self.mutations.write_async(apply).await
    }

    /// Run `PRAGMA wal_checkpoint(...)` on the sole writer's connection outside any transaction.
    ///
    /// Serializes on the writer queue between transactions without emitting transaction outcome or
    /// duration telemetry to [`WriterObserver`].
    pub fn checkpoint(&self, mode: CheckpointMode) -> Result<WalCheckpoint, WriteError> {
        self.mutations.checkpoint(mode)
    }

    /// Readiness ping on the dedicated health connection, which request reads never share.
    pub fn ping(&self) -> Result<(), ReadError> {
        self.health
            .read(|conn| conn.query_row("SELECT 1", [], |_| Ok(())))
    }

    /// Mark this database handle unready (for graceful pre-shutdown draining).
    pub fn stop_readiness(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// Ready unless shutdown has begun or the health connection cannot query SQLite.
    ///
    /// A full write queue is backpressure, not unreadiness, so it never factors in.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && self.ping().is_ok()
    }

    /// Returns `true` if write admission has closed due to shutdown or writer exit.
    pub fn is_closed(&self) -> bool {
        self.mutations.is_closed()
    }

    /// Current time from the writer's clock (pinnable under `test-support`).
    pub fn now(&self) -> SystemTime {
        self.mutations.now()
    }

    /// The writer's clock, pinnable in tests via [`WriterClock::pin`].
    #[cfg(any(test, feature = "test-support"))]
    pub fn clock(&self) -> &WriterClock {
        self.mutations.clock()
    }

    /// Reserve every remaining free slot in the write queue until the returned [`FullQueue`] drops.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fill_queue(&self) -> FullQueue {
        self.mutations.fill_queue()
    }

    /// Hold the writer thread until the returned [`ReplySender`] is sent to or dropped.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold(&self) -> (ReplyReceiver<()>, ReplySender<()>) {
        self.mutations.hold()
    }

    /// Arm an injected transaction failure after the next `skip` commits.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_commit_after(&self, skip: usize) {
        self.mutations.fail_commit_after(skip);
    }
}

impl fmt::Debug for Database {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Database")
            .field("readers", &self.readers)
            .field("ready", &self.ready.load(Ordering::Acquire))
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

impl MutationSender {
    /// Admit a transactional write closure to the sole writer and block until its reply arrives.
    pub fn write<T, E, F>(&self, apply: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<WriteError> + Send + 'static,
        F: FnOnce(&mut ::rusqlite::Transaction<'_>, SystemTime) -> Result<T, E> + Send + 'static,
    {
        self.writer
            .send_task(|respond_to| TransactionCommand { apply, respond_to })
            .map_err(|err| E::from(WriteError::from(err)))?
    }

    /// Admit a transactional write closure non-blockingly and await its result without blocking an
    /// async executor.
    ///
    /// Admission happens on the first poll, and unlike blocking [`Self::write`], `write_async`
    /// does not enforce [`OpenOptions::queue_wait`] internally — wrap the future in your async
    /// runtime's timeout if desired. Dropping the future after first poll leaves the admitted
    /// transaction running to completion with [`WriteOutcome::ReplyLost`].
    pub async fn write_async<T, E, F>(&self, apply: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<WriteError> + Send + 'static,
        F: FnOnce(&mut ::rusqlite::Transaction<'_>, SystemTime) -> Result<T, E> + Send + 'static,
    {
        let future = self
            .writer
            .send_task_async(|respond_to| TransactionCommand { apply, respond_to })
            .map_err(|err| E::from(WriteError::from(err)))?;
        future.await.map_err(|err| E::from(WriteError::from(err)))?
    }

    /// Run `PRAGMA wal_checkpoint(...)` on the sole writer's connection outside any transaction.
    pub fn checkpoint(&self, mode: CheckpointMode) -> Result<WalCheckpoint, WriteError> {
        self.writer
            .send_task(|respond_to| CheckpointCommand { mode, respond_to })
            .map_err(WriteError::from)?
    }

    /// Returns `true` if write admission has closed due to shutdown or writer exit.
    pub fn is_closed(&self) -> bool {
        self.writer.is_closed()
    }

    /// Current time from the writer's clock (pinnable under `test-support`).
    pub fn now(&self) -> SystemTime {
        self.writer.now()
    }

    /// The durable queue producer when the database was opened with [`Database::open_durable`].
    #[cfg(feature = "durable")]
    pub fn try_durable(&self) -> Option<&durable::Producer> {
        self.durable.as_ref()
    }

    /// The durable queue producer; panics if the database was opened without a durable queue.
    #[cfg(feature = "durable")]
    pub fn durable(&self) -> &durable::Producer {
        self.durable
            .as_ref()
            .expect("database was opened without a durable command queue")
    }

    /// The writer's clock, pinnable in tests via [`WriterClock::pin`].
    #[cfg(any(test, feature = "test-support"))]
    pub fn clock(&self) -> &WriterClock {
        self.writer.clock()
    }

    /// Reserve every remaining free slot in the write queue until the returned [`FullQueue`] drops.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fill_queue(&self) -> FullQueue {
        self.writer.fill_queue()
    }

    /// Hold the writer thread until the returned [`ReplySender`] is sent to or dropped.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold(&self) -> (ReplyReceiver<()>, ReplySender<()>) {
        self.writer.hold()
    }

    /// Arm an injected transaction failure after the next `skip` commits.
    ///
    /// Returns once the writer thread has armed the countdown, so every write admitted afterward
    /// counts toward `skip`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_commit_after(&self, skip: usize) {
        self.writer
            .send_task(|respond_to| FailCommitCommand { skip, respond_to })
            .expect("the writer arms the injected failure");
    }
}

impl fmt::Debug for MutationSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MutationSender")
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

impl ReadOnlyDatabase {
    /// Open an existing SQLite database strictly read-only (`SQLITE_OPEN_READ_ONLY` +
    /// `PRAGMA query_only = ON`).
    pub fn open(path: &Path, reader_max_connections: u32) -> Result<Self, OpenError> {
        if reader_max_connections == 0 {
            return Err(OpenError::InvalidOption(
                "the read-only pool needs at least one connection",
            ));
        }
        let readers = ReadPool::open(
            path,
            reader_max_connections,
            DEFAULT_LOCK_WAIT,
            DEFAULT_LOCK_WAIT,
        )?;
        let health = ReadPool::open(path, 1, DEFAULT_LOCK_WAIT, DEFAULT_HEALTH_WAIT)?;
        Ok(Self {
            readers,
            health,
            ready: Arc::new(AtomicBool::new(true)),
        })
    }

    /// The bounded read-only connection pool.
    pub fn readers(&self) -> &ReadPool {
        &self.readers
    }

    /// Run a read-only query against a checked-out connection from [`Self::readers`].
    pub fn read<T>(
        &self,
        f: impl FnOnce(&::rusqlite::Connection) -> ::rusqlite::Result<T>,
    ) -> Result<T, ReadError> {
        self.readers.read(f)
    }

    /// Run a fallible read-only closure returning a custom error type against [`Self::readers`].
    pub fn try_read<T, E>(
        &self,
        f: impl FnOnce(&::rusqlite::Connection) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<ReadError>,
    {
        self.readers.try_read(f)
    }

    /// Readiness ping on the dedicated health connection.
    pub fn ping(&self) -> Result<(), ReadError> {
        self.health
            .read(|conn| conn.query_row("SELECT 1", [], |_| Ok(())))
    }

    /// Mark this handle unready.
    pub fn stop_readiness(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// Ready unless [`Self::stop_readiness`] or [`Self::close`] was called, or the health
    /// connection cannot query SQLite.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && self.ping().is_ok()
    }

    /// Close idle read-only connections immediately and mark the handle unready.
    ///
    /// Any already checked-out [`ReadConnection`] handles remain open until dropped, at which
    /// point they close immediately instead of returning to the pool.
    pub fn close(&self) {
        self.ready.store(false, Ordering::Release);
        self.readers.close();
        self.health.close();
    }
}

impl fmt::Debug for ReadOnlyDatabase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadOnlyDatabase")
            .field("readers", &self.readers)
            .field("ready", &self.ready.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl Writer {
    /// Mark unready, close admission, drain all admitted writes in FIFO order, close and drain the
    /// read pools, and close the writable SQLite connection cleanly.
    ///
    /// Do not hold a checked-out [`ReadConnection`] on the thread calling `shutdown()` (or block
    /// releasing one on `shutdown()` returning), as shutdown waits for active reader checkouts to
    /// drop before closing the writable connection so SQLite checkpoints and removes `-wal`.
    pub fn shutdown(mut self) -> Result<(), ShutdownError> {
        self.ready.store(false, Ordering::Release);
        match self.handle.take().expect("writer already shut down") {
            WriterLifecycle::Standard(handle) => handle.shutdown(),
            #[cfg(feature = "durable")]
            WriterLifecycle::Durable(handle) => handle.shutdown(),
        }
    }

    /// Returns `true` if the writer thread has already terminated.
    pub fn is_finished(&self) -> bool {
        match self.handle.as_ref() {
            None => true,
            Some(WriterLifecycle::Standard(handle)) => handle.is_finished(),
            #[cfg(feature = "durable")]
            Some(WriterLifecycle::Durable(handle)) => handle.is_finished(),
        }
    }

    /// Close and abort the writer queue immediately without draining, waiting for the writer
    /// thread (and durable appender thread, if present) to stop.
    #[cfg(any(test, feature = "test-support"))]
    pub fn abort_for_test(mut self) {
        self.ready.store(false, Ordering::Release);
        match self.handle.take() {
            None => {}
            Some(WriterLifecycle::Standard(handle)) => handle.abort_for_test(),
            #[cfg(feature = "durable")]
            Some(WriterLifecycle::Durable(handle)) => handle.abort_for_test(),
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.ready.store(false, Ordering::Release);
        // Dropping `self.handle` (if not already taken by `shutdown`/`abort_for_test`) aborts the
        // underlying `WriterHandle` non-blockingly.
    }
}

impl fmt::Debug for Writer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Writer")
            .field("finished", &self.is_finished())
            .finish_non_exhaustive()
    }
}

struct TransactionCommand<F, T, E> {
    apply: F,
    respond_to: ReplySender<Result<T, E>>,
}

impl<F, T, E> QueueTask<WriterState> for TransactionCommand<F, T, E>
where
    T: Send + 'static,
    E: From<WriteError> + Send + 'static,
    F: FnOnce(&mut ::rusqlite::Transaction<'_>, SystemTime) -> Result<T, E> + Send + 'static,
{
    fn execute(
        self: Box<Self>,
        cx: &mut WriteContext<'_, WriterState>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
        enum TxOutcome<T, E> {
            BeginFailed(::rusqlite::Error),
            Committed(T),
            CommitFailed(::rusqlite::Error),
            RolledBack(E),
            RollbackFailed {
                apply_err: E,
                rollback_err: ::rusqlite::Error,
            },
        }

        let Self { apply, respond_to } = *self;
        let now = cx.now();
        let outcome = {
            let state = cx.resource();
            match state
                .connection
                .transaction_with_behavior(::rusqlite::TransactionBehavior::Immediate)
            {
                Err(err) => TxOutcome::BeginFailed(err),
                Ok(mut tx) => {
                    let applied = apply(&mut tx, now);

                    #[cfg(any(test, feature = "test-support"))]
                    let applied = match state.fail_commit.take() {
                        Some(0) => applied.and_then(|_| {
                            Err(E::from(WriteError::Database(
                                ::rusqlite::Error::InvalidQuery,
                            )))
                        }),
                        Some(skip) => {
                            state.fail_commit = Some(skip - 1);
                            applied
                        }
                        None => applied,
                    };

                    match applied {
                        Ok(value) => match tx.commit() {
                            Ok(()) => TxOutcome::Committed(value),
                            Err(err) => TxOutcome::CommitFailed(err),
                        },
                        Err(apply_err) => match tx.rollback() {
                            Ok(()) => TxOutcome::RolledBack(apply_err),
                            Err(rollback_err) => TxOutcome::RollbackFailed {
                                apply_err,
                                rollback_err,
                            },
                        },
                    }
                }
            }
        };

        match outcome {
            TxOutcome::BeginFailed(err) => {
                let busy = is_sqlite_busy(&err);
                let fault = if busy {
                    None
                } else {
                    Some(format!("begin a write transaction: {err}"))
                };
                cx.finish(WriteOutcome::Failed);
                if respond_to
                    .send(Err(E::from(WriteError::Database(err))))
                    .is_err()
                {
                    cx.report_reply_lost();
                }
                match fault {
                    None => Ok(()),
                    Some(msg) => Err(msg.into()),
                }
            }
            TxOutcome::Committed(value) => {
                cx.finish(WriteOutcome::Committed);
                if respond_to.send(Ok(value)).is_err() {
                    cx.report_reply_lost();
                }
                Ok(())
            }
            // Commit durability is unknown, so leave the reply channel unanswered so the caller
            // receives `WriteError::OutcomeUnknown`.
            TxOutcome::CommitFailed(err) => {
                cx.finish(WriteOutcome::Failed);
                drop(respond_to);
                Err(format!("commit a write transaction: {err}").into())
            }
            TxOutcome::RolledBack(err) => {
                cx.finish(WriteOutcome::RolledBack);
                if respond_to.send(Err(err)).is_err() {
                    cx.report_reply_lost();
                }
                Ok(())
            }
            TxOutcome::RollbackFailed {
                apply_err,
                rollback_err,
            } => {
                cx.finish(WriteOutcome::Failed);
                if respond_to.send(Err(apply_err)).is_err() {
                    cx.report_reply_lost();
                }
                Err(format!("roll back a write transaction: {rollback_err}").into())
            }
        }
    }
}

struct CheckpointCommand {
    mode: CheckpointMode,
    respond_to: ReplySender<Result<WalCheckpoint, WriteError>>,
}

impl QueueTask<WriterState> for CheckpointCommand {
    fn execute(
        self: Box<Self>,
        cx: &mut WriteContext<'_, WriterState>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
        let Self { mode, respond_to } = *self;
        let result = cx
            .resource()
            .connection
            .query_row(mode.pragma_sql(), [], |row| {
                Ok(WalCheckpoint {
                    busy: row.get(0)?,
                    log_frames: row.get(1)?,
                    checkpointed_frames: row.get(2)?,
                })
            })
            .map_err(WriteError::Database);
        cx.drop_active();
        let _ = respond_to.send(result);
        Ok(())
    }
}

#[cfg(any(test, feature = "test-support"))]
struct FailCommitCommand {
    skip: usize,
    respond_to: ReplySender<()>,
}

#[cfg(any(test, feature = "test-support"))]
impl QueueTask<WriterState> for FailCommitCommand {
    fn execute(
        self: Box<Self>,
        cx: &mut WriteContext<'_, WriterState>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
        let Self { skip, respond_to } = *self;
        cx.resource().fail_commit = Some(skip);
        cx.drop_active();
        let _ = respond_to.send(());
        Ok(())
    }
}
