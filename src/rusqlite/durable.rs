//! Durable command queue adapter for the `rusqlite` SQLite backend, built directly on
//! [`crate::durable::generic`].
//!
//! Uses the exact same `SOLEWQ01` journal format and `write_operation_receipts` SQLite schema as
//! the `sqlx-sqlite` backend ([`RECEIPTS_TABLE_SQL`]), so journals and receipts are
//! wire-compatible across both SQLite backends.
//!
//! # Example
//!
//! ```
//! use std::{sync::Arc, time::SystemTime};
//! use sole_writer::{
//!     rusqlite::{
//!         durable::{MessageCodec, Operation, Outcome, State, RECEIPTS_TABLE_SQL},
//!         Database, WriteError,
//!     },
//!     NoopObserver, OpenOptions,
//! };
//! use uuid::Uuid;
//!
//! struct NoteCommands;
//! struct InsertNote(String);
//!
//! impl MessageCodec for NoteCommands {
//!     fn queue(&self) -> &'static str {
//!         "notes"
//!     }
//!
//!     fn decode(
//!         &self,
//!         payload: &[u8],
//!     ) -> Result<Box<dyn Operation>, Box<dyn std::error::Error + Send + Sync + 'static>> {
//!         let text = std::str::from_utf8(payload)?.to_owned();
//!         Ok(Box::new(InsertNote(text)))
//!     }
//! }
//!
//! impl Operation for InsertNote {
//!     fn apply(
//!         &self,
//!         conn: &mut rusqlite::Transaction<'_>,
//!         _now: SystemTime,
//!     ) -> Result<Outcome, WriteError> {
//!         conn.execute("INSERT INTO notes(body) VALUES (?1)", [&self.0])?;
//!         Ok(Outcome::Succeeded)
//!     }
//! }
//!
//! let dir = tempfile::tempdir()?;
//! let (db, writer) = Database::open_durable(
//!     OpenOptions::new(dir.path().join("app.sqlite3"), 32),
//!     |conn| -> rusqlite::Result<()> {
//!         conn.execute_batch(RECEIPTS_TABLE_SQL)?;
//!         conn.execute_batch("CREATE TABLE IF NOT EXISTS notes (body TEXT NOT NULL);")
//!     },
//!     Arc::new(NoopObserver),
//!     Arc::new(NoteCommands),
//! )?;
//!
//! let op_id = Uuid::new_v4();
//! let receipt = db.mutations().durable().submit(op_id, b"hello".to_vec())?;
//! assert!(matches!(receipt.state, State::Queued | State::Succeeded));
//!
//! // Re-submitting the same `(op_id, payload)` is idempotent.
//! let again = db.mutations().durable().submit(op_id, b"hello".to_vec())?;
//! assert_eq!(again.operation_id, op_id);
//!
//! writer.shutdown()?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::{sync::Arc, time::SystemTime};

use uuid::Uuid;

use crate::{
    core::WriteContext,
    durable::generic::{
        ApplyError, BoxError, DurableCodec, DurableExecutor, EntryMeta, ReceiptReadError,
        ReceiptReader,
    },
    WriteOutcome,
};

use super::{is_sqlite_busy, ReadPool, WriteError, WriterState};

#[cfg(any(test, feature = "test-support"))]
pub use crate::durable::generic::{directory, journal_path};
pub use crate::durable::{
    generic::{ensure_rollback_safe, Producer},
    DurableError, Outcome, Receipt, State, SubmitError, MAX_PAYLOAD, RECEIPTS_TABLE_SQL,
};

/// The journaled commands this application accepts for [`super::Database::open_durable`].
///
/// Replay decodes journal records before higher-level domain services exist, so the kernel carries
/// payloads opaquely and calls [`Self::decode`] before journaling, during startup recovery, and on
/// each writer turn.
pub trait MessageCodec: Send + Sync + 'static {
    /// Persistent queue name used for `<queue>.wal`, `<queue>.lock`, `<queue>.next`, and
    /// `write_operation_receipts.queue`.
    fn queue(&self) -> &'static str;

    /// Decode `payload` into an [`Operation`], or return an error if invalid/unsupported.
    fn decode(&self, payload: &[u8]) -> Result<Box<dyn Operation>, BoxError>;
}

/// One decoded journaled operation executed inside a `BEGIN IMMEDIATE` transaction on the sole
/// `rusqlite` writer thread.
pub trait Operation: Send + Sync {
    /// Apply this operation on `conn` at the writer's `now`.
    ///
    /// Returning `Err` rolls the transaction back; the writer retries up to 3 attempts and then
    /// records a `"failed"` rejection receipt without stopping the writer thread.
    fn apply(
        &self,
        conn: &mut ::rusqlite::Transaction<'_>,
        now: SystemTime,
    ) -> Result<Outcome, WriteError>;
}

pub(crate) struct CommandsAdapter(pub(crate) Arc<dyn MessageCodec>);

impl DurableCodec for CommandsAdapter {
    type Operation = dyn Operation;

    fn queue(&self) -> &'static str {
        self.0.queue()
    }

    fn decode(&self, payload: &[u8]) -> Result<Box<dyn Operation>, BoxError> {
        self.0.decode(payload)
    }
}

fn is_corrupt_sqlite_error(err: &::rusqlite::Error) -> bool {
    matches!(
        err,
        ::rusqlite::Error::InvalidColumnType(..)
            | ::rusqlite::Error::InvalidColumnName(..)
            | ::rusqlite::Error::InvalidColumnIndex(..)
            | ::rusqlite::Error::FromSqlConversionFailure(..)
            | ::rusqlite::Error::IntegralValueOutOfRange(..)
    )
}

fn classify_sqlite_read_error(err: ::rusqlite::Error) -> ReceiptReadError {
    if is_corrupt_sqlite_error(&err) {
        ReceiptReadError::Corrupt(Box::new(err))
    } else {
        ReceiptReadError::Transient(Box::new(err))
    }
}

pub(crate) struct ReadPoolReceiptReader(pub(crate) ReadPool);

impl ReceiptReader for ReadPoolReceiptReader {
    fn receipt(
        &self,
        id: Uuid,
        queue: &str,
    ) -> Result<Option<(Vec<u8>, Receipt)>, ReceiptReadError> {
        let conn = self
            .0
            .get()
            .map_err(|err| ReceiptReadError::Transient(Box::new(err)))?;
        let mut stmt = conn
            .prepare(
                "SELECT payload_hash, state, error_code \
                 FROM write_operation_receipts \
                 WHERE operation_id = ?1 AND queue = ?2",
            )
            .map_err(classify_sqlite_read_error)?;
        let mut rows = stmt
            .query(::rusqlite::params![id.to_string(), queue])
            .map_err(classify_sqlite_read_error)?;
        let Some(row) = rows.next().map_err(classify_sqlite_read_error)? else {
            return Ok(None);
        };
        let payload_hash: Vec<u8> = row.get(0).map_err(classify_sqlite_read_error)?;
        if payload_hash.len() != 32 {
            return Err(ReceiptReadError::Corrupt(
                format!(
                    "invalid durable receipt payload_hash length: {}",
                    payload_hash.len()
                )
                .into(),
            ));
        }
        let state_str: String = row.get(1).map_err(classify_sqlite_read_error)?;
        let error_code: Option<String> = row.get(2).map_err(classify_sqlite_read_error)?;
        let state = match state_str.as_str() {
            "succeeded" => State::Succeeded,
            "rejected" => State::Rejected,
            other => {
                return Err(ReceiptReadError::Corrupt(
                    format!("invalid durable receipt state: {other}").into(),
                ));
            }
        };
        Ok(Some((
            payload_hash,
            Receipt {
                operation_id: id,
                state,
                error_code,
            },
        )))
    }
}

pub(crate) struct SqliteDurableExecutor;

fn record_receipt(
    tx: &mut ::rusqlite::Transaction<'_>,
    meta: EntryMeta<'_>,
    rejection: Option<&str>,
) -> Result<(), WriteError> {
    tx.execute(
        "INSERT INTO write_operation_receipts \
         (operation_id, queue, payload_hash, state, error_code, completed_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        ::rusqlite::params![
            meta.id.to_string(),
            meta.queue,
            meta.payload_hash.as_slice(),
            if rejection.is_some() {
                "rejected"
            } else {
                "succeeded"
            },
            rejection,
            crate::durable::rfc3339_system_time(meta.now),
        ],
    )?;
    Ok(())
}

fn run_durable_tx(
    cx: &mut WriteContext<'_, WriterState>,
    body: impl FnOnce(&mut ::rusqlite::Transaction<'_>) -> Result<(), WriteError>,
) -> Result<(), ApplyError> {
    enum TxOutcome {
        BeginFailed(::rusqlite::Error),
        Committed,
        CommitFailed(::rusqlite::Error),
        RolledBack(WriteError),
        RollbackFailed { rollback_err: ::rusqlite::Error },
    }

    let outcome = {
        let state = cx.resource();
        match state
            .connection
            .transaction_with_behavior(::rusqlite::TransactionBehavior::Immediate)
        {
            Err(err) => TxOutcome::BeginFailed(err),
            Ok(mut tx) => {
                let applied = body(&mut tx);

                #[cfg(any(test, feature = "test-support"))]
                let applied = match state.fail_commit.take() {
                    Some(0) => applied
                        .and_then(|_| Err(WriteError::Database(::rusqlite::Error::InvalidQuery))),
                    Some(skip) => {
                        state.fail_commit = Some(skip - 1);
                        applied
                    }
                    None => applied,
                };

                match applied {
                    Ok(()) => match tx.commit() {
                        Ok(()) => TxOutcome::Committed,
                        Err(err) => TxOutcome::CommitFailed(err),
                    },
                    Err(err) => match tx.rollback() {
                        Ok(()) => TxOutcome::RolledBack(err),
                        Err(rollback_err) => TxOutcome::RollbackFailed { rollback_err },
                    },
                }
            }
        }
    };

    match outcome {
        TxOutcome::BeginFailed(err) => {
            let busy = is_sqlite_busy(&err);
            cx.finish(WriteOutcome::Failed);
            if busy {
                Err(ApplyError::Retryable(Box::new(WriteError::Database(err))))
            } else {
                Err(ApplyError::Fatal(
                    format!("begin a durable write transaction: {err}").into(),
                ))
            }
        }
        TxOutcome::Committed => {
            cx.finish(WriteOutcome::Committed);
            Ok(())
        }
        TxOutcome::CommitFailed(err) => {
            cx.finish(WriteOutcome::Failed);
            Err(ApplyError::Fatal(
                format!("commit a durable write transaction: {err}").into(),
            ))
        }
        TxOutcome::RolledBack(err) => {
            cx.finish(WriteOutcome::RolledBack);
            Err(ApplyError::Retryable(Box::new(err)))
        }
        TxOutcome::RollbackFailed { rollback_err } => {
            cx.finish(WriteOutcome::Failed);
            Err(ApplyError::Fatal(
                format!("roll back a durable write transaction: {rollback_err}").into(),
            ))
        }
    }
}

impl DurableExecutor<WriterState, dyn Operation> for SqliteDurableExecutor {
    fn apply(
        &self,
        cx: &mut WriteContext<'_, WriterState>,
        meta: EntryMeta<'_>,
        operation: &dyn Operation,
    ) -> Result<(), ApplyError> {
        run_durable_tx(cx, |tx| {
            let prior: Option<Vec<u8>> = {
                let mut stmt = tx.prepare(
                    "SELECT payload_hash FROM write_operation_receipts WHERE operation_id = ?1",
                )?;
                let mut rows = stmt.query([meta.id.to_string()])?;
                match rows.next()? {
                    Some(row) => Some(row.get(0)?),
                    None => None,
                }
            };
            if let Some(hash) = prior {
                if hash.as_slice() != meta.payload_hash {
                    return Err(WriteError::Invariant("durable operation identity mismatch"));
                }
                return Ok(());
            }
            let rejection = match operation.apply(tx, meta.now)? {
                Outcome::Succeeded => None,
                Outcome::Rejected(code) => Some(code),
            };
            record_receipt(tx, meta, rejection)
        })
    }

    fn reject(
        &self,
        cx: &mut WriteContext<'_, WriterState>,
        meta: EntryMeta<'_>,
        code: &'static str,
    ) -> Result<(), ApplyError> {
        run_durable_tx(cx, |tx| record_receipt(tx, meta, Some(code)))
    }
}

#[cfg(any(test, feature = "test-support"))]
struct TestCommands;

/// Test command set for tests that open a `rusqlite` database with a durable queue.
///
/// Mirrors `sole_writer::durable::test_commands()`: writes each opaque non-empty payload into
/// `durable_test_applications(payload)`.
#[cfg(any(test, feature = "test-support"))]
pub fn test_commands() -> Arc<dyn MessageCodec> {
    Arc::new(TestCommands)
}

#[cfg(any(test, feature = "test-support"))]
impl MessageCodec for TestCommands {
    fn queue(&self) -> &'static str {
        "test"
    }

    fn decode(&self, payload: &[u8]) -> Result<Box<dyn Operation>, BoxError> {
        if payload.is_empty() {
            return Err("empty test command".into());
        }
        Ok(Box::new(TestOperation(payload.to_vec())))
    }
}

#[cfg(any(test, feature = "test-support"))]
struct TestOperation(Vec<u8>);

#[cfg(any(test, feature = "test-support"))]
impl Operation for TestOperation {
    fn apply(
        &self,
        conn: &mut ::rusqlite::Transaction<'_>,
        _now: SystemTime,
    ) -> Result<Outcome, WriteError> {
        conn.execute(
            "INSERT INTO durable_test_applications(payload) VALUES (?1)",
            [self.0.as_slice()],
        )?;
        Ok(Outcome::Succeeded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_sqlite_read_error_distinguishes_corrupt_from_transient() {
        let corrupt_errors = [
            ::rusqlite::Error::InvalidColumnType(
                1,
                "state".into(),
                ::rusqlite::types::Type::Integer,
            ),
            ::rusqlite::Error::InvalidColumnName("state".into()),
            ::rusqlite::Error::InvalidColumnIndex(9),
            ::rusqlite::Error::FromSqlConversionFailure(
                1,
                ::rusqlite::types::Type::Text,
                "bad value".into(),
            ),
            ::rusqlite::Error::IntegralValueOutOfRange(0, 999),
        ];
        for err in corrupt_errors {
            assert!(is_corrupt_sqlite_error(&err));
            assert!(matches!(
                classify_sqlite_read_error(err),
                ReceiptReadError::Corrupt(_)
            ));
        }

        let transient_errors = [
            ::rusqlite::Error::SqliteFailure(
                ::rusqlite::ffi::Error {
                    code: ::rusqlite::ErrorCode::DatabaseBusy,
                    extended_code: 5,
                },
                None,
            ),
            ::rusqlite::Error::QueryReturnedNoRows,
        ];
        for err in transient_errors {
            assert!(!is_corrupt_sqlite_error(&err));
            assert!(matches!(
                classify_sqlite_read_error(err),
                ReceiptReadError::Transient(_)
            ));
        }
    }
}
