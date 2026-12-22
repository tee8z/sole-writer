//! Typed error enums for the `rusqlite` SQLite backend (pure `std`, no `thiserror`/`anyhow`).

use std::fmt;

use crate::core::{QueueError, SpawnError};
#[cfg(feature = "durable")]
use crate::durable::generic::DurableOpenError;

/// Failure returned by [`super::Database::write`], [`super::MutationSender::write`], or
/// [`super::Database::checkpoint`].
///
/// The key operational distinction is between [`WriteError::Unavailable`] (nothing ran; safe to
/// retry) and [`WriteError::OutcomeUnknown`] (the command was admitted and still runs to
/// completion on the writer, but the caller stopped waiting before a reply arrived).
#[derive(Debug)]
pub enum WriteError {
    /// Rejected before admission because the write queue is full or shutdown has begun.
    ///
    /// Nothing ran and no database state changed. Check [`super::Database::is_closed`] to
    /// distinguish transient queue-full backpressure (`false`) from shutdown (`true`).
    Unavailable,
    /// The write was admitted to the queue and will still run to completion on the sole writer,
    /// but the caller stopped waiting before a reply arrived — either because a blocking call's
    /// queue wait exceeded [`crate::OpenOptions::queue_wait`] or the writer stopped before
    /// replying.
    ///
    /// Note that [`super::Database::write_async`] and [`super::MutationSender::write_async`] do
    /// not enforce `queue_wait` internally (wrap them in your async runtime's timeout if needed);
    /// they return `OutcomeUnknown` only if the writer stops before replying.
    OutcomeUnknown,
    /// SQLite returned an error; the transaction rolled back cleanly and the writer kept running
    /// for subsequent commands (unless the underlying connection failed fatally).
    Database(::rusqlite::Error),
    /// The command broke an invariant its caller must uphold, so it wrote nothing.
    Invariant(&'static str),
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable => f.write_str("write queue unavailable"),
            Self::OutcomeUnknown => f.write_str("write outcome unknown"),
            Self::Database(err) => write!(f, "database error: {err}"),
            Self::Invariant(msg) => write!(f, "invariant violated: {msg}"),
        }
    }
}

impl std::error::Error for WriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(err) => Some(err),
            Self::Unavailable | Self::OutcomeUnknown | Self::Invariant(_) => None,
        }
    }
}

impl From<::rusqlite::Error> for WriteError {
    fn from(err: ::rusqlite::Error) -> Self {
        Self::Database(err)
    }
}

impl From<QueueError> for WriteError {
    fn from(err: QueueError) -> Self {
        match err {
            QueueError::Unavailable => Self::Unavailable,
            QueueError::OutcomeUnknown => Self::OutcomeUnknown,
        }
    }
}

/// Failure returned by [`super::ReadPool`], [`super::Database::read`], or
/// [`super::ReadOnlyDatabase::read`].
#[derive(Debug)]
pub enum ReadError {
    /// The read pool has been closed.
    Closed,
    /// Timed out waiting for a read-only connection from the bounded pool.
    Timeout,
    /// SQLite returned an error while opening or querying a read-only connection.
    Database(::rusqlite::Error),
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("read pool closed"),
            Self::Timeout => f.write_str("timed out acquiring a read connection"),
            Self::Database(err) => write!(f, "database error: {err}"),
        }
    }
}

impl std::error::Error for ReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(err) => Some(err),
            Self::Closed | Self::Timeout => None,
        }
    }
}

impl From<::rusqlite::Error> for ReadError {
    fn from(err: ::rusqlite::Error) -> Self {
        Self::Database(err)
    }
}

/// Failure returned by [`super::Database::open`] or [`super::ReadOnlyDatabase::open`].
#[derive(Debug)]
pub enum OpenError {
    /// An [`crate::OpenOptions`] parameter was invalid (for example zero capacity or pool size).
    InvalidOption(&'static str),
    /// Creating the database's parent directory failed.
    Io(std::io::Error),
    /// Opening or configuring a SQLite connection failed.
    Database(::rusqlite::Error),
    /// The caller-supplied migration closure returned an error.
    Migrate(Box<dyn std::error::Error + Send + Sync + 'static>),
    /// Spawning the sole-writer thread failed.
    Spawn(SpawnError),
    /// Opening or recovering the durable command journal failed.
    #[cfg(feature = "durable")]
    Durable(DurableOpenError),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidOption(msg) => write!(f, "invalid open option: {msg}"),
            Self::Io(err) => write!(f, "i/o error opening database: {err}"),
            Self::Database(err) => write!(f, "database error opening database: {err}"),
            Self::Migrate(err) => write!(f, "migration failed: {err}"),
            Self::Spawn(err) => write!(f, "failed to spawn writer thread: {err}"),
            #[cfg(feature = "durable")]
            Self::Durable(err) => write!(f, "durable queue error: {err}"),
        }
    }
}

impl std::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidOption(_) => None,
            Self::Io(err) => Some(err),
            Self::Database(err) => Some(err),
            Self::Migrate(err) => Some(err.as_ref()),
            Self::Spawn(err) => Some(err),
            #[cfg(feature = "durable")]
            Self::Durable(err) => Some(err),
        }
    }
}

impl From<std::io::Error> for OpenError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<::rusqlite::Error> for OpenError {
    fn from(err: ::rusqlite::Error) -> Self {
        Self::Database(err)
    }
}

impl From<SpawnError> for OpenError {
    fn from(err: SpawnError) -> Self {
        Self::Spawn(err)
    }
}

#[cfg(feature = "durable")]
impl From<DurableOpenError> for OpenError {
    fn from(err: DurableOpenError) -> Self {
        Self::Durable(err)
    }
}
