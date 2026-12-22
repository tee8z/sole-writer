//! Zero-dependency sole-writer kernel built purely on `std`.
//!
//! One dedicated OS thread owns a mutable resource `T` and applies admitted commands one at a
//! time in strict FIFO order. Callers hold a cheaply cloneable [`SoleWriter<T>`] handle for
//! bounded, non-blocking admission ([`SoleWriter::write`], [`SoleWriter::try_write`],
//! [`SoleWriter::write_async`], [`SoleWriter::send_task`]), while a single [`WriterHandle`]
//! owns the writer thread's graceful shutdown lifecycle.
//!
//! Because `SoleWriter<T>` only requires `T: Send + 'static` (never `Sync` or `Clone`), it fits
//! any resource that benefits from single-threaded exclusive mutation with bounded backpressure:
//! - In-memory state machines, ledgers, or caches.
//! - Append-only files or NDJSON audit logs flushed and fsynced on shutdown.
//! - Single-writer embedded stores (`redb`, LMDB/`heed`, DuckDB) or thread-affine `!Sync`
//!   handles (serial ports, single protocol sockets, FFI contexts).
//! - Async callers on any runtime via the pure-`std` [`WriteFuture`].
//!
//! # Examples
//!
//! ## In-memory ledger with domain errors and graceful drain
//!
//! ```
//! use std::collections::HashMap;
//! use sole_writer::core::{QueueError, SoleWriter, WriterOptions};
//!
//! #[derive(Debug, PartialEq, Eq)]
//! enum LedgerError {
//!     InsufficientFunds,
//!     Queue(QueueError),
//! }
//!
//! impl From<QueueError> for LedgerError {
//!     fn from(err: QueueError) -> Self {
//!         Self::Queue(err)
//!     }
//! }
//!
//! let (ledger, handle) = SoleWriter::spawn(
//!     HashMap::<String, u64>::from([("alice".into(), 100)]),
//!     WriterOptions::new(64).thread_name("ledger-writer"),
//! )?;
//!
//! // Domain errors record `WriteOutcome::RolledBack` and keep the writer running.
//! let err = ledger.try_write(|balances| {
//!     let bal = balances.get_mut("alice").unwrap();
//!     if *bal < 250 {
//!         return Err(LedgerError::InsufficientFunds);
//!     }
//!     *bal -= 250;
//!     Ok(*bal)
//! });
//! assert_eq!(err, Err(LedgerError::InsufficientFunds));
//!
//! let remaining = ledger.try_write(|balances| {
//!     let bal = balances.get_mut("alice").unwrap();
//!     *bal -= 40;
//!     Ok::<_, LedgerError>(*bal)
//! });
//! assert_eq!(remaining, Ok(60));
//!
//! // Graceful shutdown drains admitted writes and returns the owned state.
//! let final_balances = handle.shutdown()?;
//! assert_eq!(final_balances["alice"], 60);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! ## Append-only audit log flushed and synced on exit
//!
//! ```no_run
//! use std::{
//!     fs::OpenOptions,
//!     io::{BufWriter, Write},
//! };
//! use sole_writer::core::{SoleWriter, WriterOptions};
//!
//! let file = OpenOptions::new().create(true).append(true).open("audit.ndjson")?;
//! let (writer, handle) = SoleWriter::spawn_with_shutdown(
//!     BufWriter::new(file),
//!     WriterOptions::new(128).thread_name("audit-log"),
//!     |mut buf| {
//!         buf.flush()?;
//!         buf.into_inner()?.sync_all()?;
//!         Ok(())
//!     },
//! )?;
//!
//! writer.write(|buf| writeln!(buf, r#"{{"event":"boot"}}"#))??;
//! handle.shutdown()?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! ## Calling from any async runtime (zero Tokio dependency)
//!
//! ```
//! use sole_writer::core::{QueueError, SoleWriter};
//!
//! // `WriteFuture` implements `std::future::Future` using only `std`.
//! async fn append_async(
//!     writer: &SoleWriter<Vec<String>>,
//!     entry: String,
//! ) -> Result<usize, QueueError> {
//!     writer
//!         .write_async(move |log| {
//!             log.push(entry);
//!             log.len()
//!         })?
//!         .await
//! }
//! # let _ = append_async;
//! ```

mod queue;
mod reply;
mod typed;
mod writer;
pub use typed::{TypedWriter, WriteHandler};

use std::{
    fmt,
    sync::Arc,
    time::{Duration, SystemTime},
};

#[cfg(any(test, feature = "test-support"))]
use std::sync::Mutex;

use crate::{NoopObserver, WriterObserver, DEFAULT_QUEUE_WAIT};

#[cfg(any(test, feature = "test-support"))]
pub use queue::FullQueue;
#[allow(unused_imports)]
pub(crate) use queue::QueuePermit;
pub use reply::{reply_channel, RecvError, ReplyReceiver, ReplySender, WriteFuture};
pub use writer::{QueueTask, SoleWriter, WriteContext, WriterHandle};

/// Configuration for spawning a [`SoleWriter`].
#[derive(Clone)]
pub struct WriterOptions {
    /// Maximum number of commands waiting in the bounded FIFO queue. Must be greater than zero.
    pub capacity: usize,
    /// Maximum time a blocking caller waits for its admitted command to reach the front of the
    /// queue before returning [`QueueError::OutcomeUnknown`].
    pub queue_wait: Duration,
    /// Telemetry observer for queue depth, outcomes, and write durations.
    pub observer: Arc<dyn WriterObserver>,
    /// Optional OS thread name for the writer thread.
    pub thread_name: Option<String>,
}

impl WriterOptions {
    /// Create options with the given bounded queue `capacity`, [`DEFAULT_QUEUE_WAIT`],
    /// [`NoopObserver`], and no explicit thread name.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            queue_wait: DEFAULT_QUEUE_WAIT,
            observer: Arc::new(NoopObserver),
            thread_name: None,
        }
    }

    /// Set the caller queue-wait bound before reporting [`QueueError::OutcomeUnknown`].
    pub fn queue_wait(mut self, wait: Duration) -> Self {
        self.queue_wait = wait;
        self
    }

    /// Set the [`WriterObserver`] receiving admission, outcome, and duration callbacks.
    pub fn observer(mut self, observer: Arc<dyn WriterObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// Set the OS thread name for the spawned writer thread.
    pub fn thread_name(mut self, name: impl Into<String>) -> Self {
        self.thread_name = Some(name.into());
        self
    }
}

impl fmt::Debug for WriterOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriterOptions")
            .field("capacity", &self.capacity)
            .field("queue_wait", &self.queue_wait)
            .field("thread_name", &self.thread_name)
            .finish_non_exhaustive()
    }
}

/// Admission or reply-delivery failure from [`SoleWriter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueError {
    /// Rejected before admission because the queue was full or admission has closed.
    ///
    /// Nothing ran; safe to retry (check [`SoleWriter::is_closed`] to distinguish transient
    /// backpressure from shutdown).
    Unavailable,
    /// The command was admitted to the queue, but the caller stopped waiting before a reply
    /// arrived (either `queue_wait` elapsed before execution began, or the writer stopped
    /// without replying).
    OutcomeUnknown,
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable => f.write_str("write queue unavailable"),
            Self::OutcomeUnknown => f.write_str("write outcome unknown"),
        }
    }
}

impl std::error::Error for QueueError {}

/// Failure while starting a [`SoleWriter`] thread.
#[derive(Debug)]
pub enum SpawnError {
    /// `WriterOptions::capacity` was zero.
    InvalidCapacity,
    /// Spawning the OS writer thread failed.
    Io(std::io::Error),
}

impl fmt::Display for SpawnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCapacity => f.write_str("write queue capacity must be greater than zero"),
            Self::Io(err) => write!(f, "failed to spawn writer thread: {err}"),
        }
    }
}

impl std::error::Error for SpawnError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidCapacity => None,
            Self::Io(err) => Some(err),
        }
    }
}

impl From<std::io::Error> for SpawnError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

/// Failure reported by [`WriterHandle::shutdown`].
#[derive(Debug)]
pub enum ShutdownError {
    /// A command or shutdown hook returned a fatal error that stopped the writer.
    Fatal(Box<dyn std::error::Error + Send + Sync + 'static>),
    /// The writer thread panicked while executing a command or shutdown hook.
    Panicked,
}

impl fmt::Display for ShutdownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fatal(err) => write!(f, "writer stopped with fatal error: {err}"),
            Self::Panicked => f.write_str("writer thread panicked"),
        }
    }
}

impl std::error::Error for ShutdownError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Fatal(err) => Some(err.as_ref()),
            Self::Panicked => None,
        }
    }
}

/// The writer's wall clock: [`SystemTime::now`] in production, optionally pinned in tests.
#[derive(Clone, Default)]
pub struct WriterClock {
    #[cfg(any(test, feature = "test-support"))]
    pinned: Arc<Mutex<Option<SystemTime>>>,
}

impl WriterClock {
    /// Current time according to this writer's clock.
    pub fn now(&self) -> SystemTime {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(pinned) = *self.pinned.lock().unwrap_or_else(|e| e.into_inner()) {
            return pinned;
        }
        SystemTime::now()
    }

    /// Pin the clock to `at`, or pass `None` to return to [`SystemTime::now`].
    /// Returns the previous pin.
    #[cfg(any(test, feature = "test-support"))]
    pub fn pin(&self, at: Option<SystemTime>) -> Option<SystemTime> {
        std::mem::replace(
            &mut *self.pinned.lock().unwrap_or_else(|e| e.into_inner()),
            at,
        )
    }
}

impl fmt::Debug for WriterClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(any(test, feature = "test-support"))]
        {
            let pinned = *self.pinned.lock().unwrap_or_else(|e| e.into_inner());
            f.debug_struct("WriterClock")
                .field("pinned", &pinned)
                .finish()
        }
        #[cfg(not(any(test, feature = "test-support")))]
        {
            f.debug_struct("WriterClock").finish()
        }
    }
}
