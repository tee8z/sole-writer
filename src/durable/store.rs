//! Journal identity and completion are checked on the application's existing SQLite writer.
use sqlx::{Row, SqliteConnection, SqlitePool};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};
use uuid::Uuid;

use super::{Entry, Operation, Outcome, Receipt, State};
use crate::WriteError;

/// SQLite DDL for the receipt table required by the `durable` command queue.
pub const RECEIPTS_TABLE_SQL: &str = "\
CREATE TABLE IF NOT EXISTS write_operation_receipts (
    operation_id TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    payload_hash BLOB NOT NULL CHECK (length(payload_hash) = 32),
    state TEXT NOT NULL CHECK (state IN ('succeeded', 'rejected')),
    error_code TEXT,
    completed_at TEXT NOT NULL
) STRICT;";

pub(super) fn rfc3339(t: OffsetDateTime) -> String {
    t.format(&Rfc3339).expect("in-range year")
}

pub(super) async fn receipt(
    pool: &SqlitePool,
    id: Uuid,
    queue: &str,
) -> Result<Option<(Vec<u8>, Receipt)>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT payload_hash,state,error_code FROM write_operation_receipts WHERE operation_id=? AND queue=?",
    )
    .bind(id.to_string())
    .bind(queue)
    .fetch_optional(pool)
    .await?;
    row.map(|row| {
        let state: String = row.try_get("state")?;
        let state = match state.as_str() {
            "succeeded" => State::Succeeded,
            "rejected" => State::Rejected,
            _ => return Err(sqlx::Error::Protocol("invalid durable receipt".into())),
        };
        Ok((
            row.try_get("payload_hash")?,
            Receipt {
                operation_id: id,
                state,
                error_code: row.try_get("error_code")?,
            },
        ))
    })
    .transpose()
}

/// Apply `entry`'s `operation` once, deciding and stamping with the writer's `now`. An entry
/// whose ID already carries a receipt applies nothing: that is what makes replaying a journal
/// record whose changes committed before compaction idempotent.
pub(super) async fn apply(
    conn: &mut SqliteConnection,
    entry: &Entry,
    operation: &dyn Operation,
    now: OffsetDateTime,
    queue: &str,
) -> Result<(), WriteError> {
    let prior: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT payload_hash FROM write_operation_receipts WHERE operation_id=?",
    )
    .bind(entry.id.to_string())
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(hash) = prior {
        if hash != entry.hash() {
            return Err(WriteError::Invariant("durable operation identity mismatch"));
        }
        return Ok(());
    }
    let rejection = match operation.apply(&mut *conn, now).await? {
        Outcome::Succeeded => None,
        Outcome::Rejected(code) => Some(code),
    };
    record(conn, entry, rejection, now, queue).await
}

/// Reject `entry` with `code`, changing nothing else.
pub(super) async fn reject(
    conn: &mut SqliteConnection,
    entry: &Entry,
    code: &'static str,
    now: OffsetDateTime,
    queue: &str,
) -> Result<(), WriteError> {
    record(conn, entry, Some(code), now, queue).await
}

/// The receipt that completes `entry`, at the writer's `now`: succeeded, or rejected with a code.
async fn record(
    conn: &mut SqliteConnection,
    entry: &Entry,
    rejection: Option<&str>,
    now: OffsetDateTime,
    queue: &str,
) -> Result<(), WriteError> {
    sqlx::query(
        "INSERT INTO write_operation_receipts(operation_id,queue,payload_hash,state,error_code,completed_at) VALUES(?,?,?,?,?,?)",
    )
    .bind(entry.id.to_string())
    .bind(queue)
    .bind(entry.hash().as_slice())
    .bind(if rejection.is_some() {
        "rejected"
    } else {
        "succeeded"
    })
    .bind(rejection)
    .bind(rfc3339(now))
    .execute(conn)
    .await?;
    Ok(())
}
