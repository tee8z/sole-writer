//! Durable business commands use the existing bounded queue and sole SQLite writer.
//!
//! A journaled command outlives the process, and replay decodes one before any domain service
//! exists, so this module carries each command as an opaque payload. The application's
//! [`Commands`] reads it, and [`crate::Database::open_durable`] injects that command set. What
//! stays here is the operation identity, the journal, the retries, and the receipt.
use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::{anyhow, ensure, Context, Result};
use futures::future::BoxFuture;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{SqliteConnection, SqlitePool};
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    store::{ActiveGuard, Admitted, Applied, WriteCommand},
    writer::{transact, WriterContext},
    WriteError, WriterObserver,
};

mod backoff;
mod journal;
mod store;

pub use store::RECEIPTS_TABLE_SQL;

use backoff::Backoff;

/// The journal codec's fuzz-only adapters, and the replay the `durable_journal` target reads.
#[cfg(fuzzing)]
pub mod fuzzing;

/// The largest payload one journal record carries, which also bounds what a submission holds
/// in memory. The application's command codec keeps inside it.
pub const MAX_PAYLOAD: usize = 8192;
/// Retries of a failed receipt read in the append owner, after the first attempt. When they run
/// out, that submission gets [`SubmitError::Storage`] and the owner serves the next one.
const READ_RETRIES: u32 = 2;
const READ_RETRY_BASE: Duration = Duration::from_millis(100);
const READ_RETRY_CAP: Duration = Duration::from_secs(1);

/// The private directory this database's queue files live in.
pub(crate) fn queue_directory(database: &std::path::Path) -> Result<std::path::PathBuf> {
    let mut name = database
        .file_name()
        .context("database file name")?
        .to_os_string();
    name.push(".queues");
    Ok(database.with_file_name(name))
}

/// The private directory this database's queue files live in, exposed as a test seam for
/// rollback-safety tests in downstream crates.
#[cfg(any(test, feature = "test-support"))]
pub fn directory(database: &std::path::Path) -> Result<std::path::PathBuf> {
    queue_directory(database)
}

/// The journal file `queue` appends to under this database. A seam callers' tests need, to
/// read a record back without spelling the kernel's file layout themselves; no production caller
/// names a queue's file.
#[cfg(any(test, feature = "test-support"))]
pub fn journal_path(database: &std::path::Path, queue: &str) -> Result<std::path::PathBuf> {
    Ok(queue_directory(database)?.join(format!("{queue}.wal")))
}

/// Refuse a schema rollback while any journal in this database's queue directory still holds
/// bytes. The kernel names no queue, so the guard asks the directory rather than one file:
/// every `<queue>.wal` an application has opened here is checked.
pub async fn ensure_rollback_safe(database: &std::path::Path) -> Result<()> {
    let mut journals = match tokio::fs::read_dir(queue_directory(database)?).await {
        Ok(journals) => journals,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    while let Some(journal) = journals.next_entry().await? {
        let path = journal.path();
        if path.extension().is_some_and(|extension| extension == "wal") {
            ensure!(
                journal.metadata().await?.len() == 0,
                "drain durable queue journals before rolling back durable receipt schema"
            );
        }
    }
    Ok(())
}

/// The journaled commands this application accepts. Replay decodes a journal record before any
/// domain service exists, so this kernel carries every payload opaquely and the application
/// injects its own command set at [`crate::Database::open_durable`].
pub trait Commands: Send + Sync + 'static {
    /// The name this command set's queue is stored under: its journal files are `<queue>.wal`,
    /// `<queue>.lock` and `<queue>.next` in the database's `.queues` directory, and every
    /// receipt row carries it in `write_operation_receipts.queue`. It is persisted data, so a
    /// release keeps naming what earlier releases wrote.
    fn queue(&self) -> &'static str;

    /// The operation `payload` encodes, or an error when it is not a command this release
    /// accepts. The kernel decodes a submission before journaling it, every record of a
    /// journal before replaying it, and each entry once per writer turn.
    fn decode(&self, payload: &[u8]) -> Result<Box<dyn Operation>>;
}

/// One decoded journaled operation. The writer retries an attempt that rolled back, so applying
/// borrows the operation instead of consuming it, and a borrow lives across the writer's awaits.
pub trait Operation: Send + Sync {
    /// Apply this operation on `conn`, at the writer's `now`. `Err` rolls the attempt back; the
    /// kernel decides whether another attempt follows and records the receipt either way.
    fn apply<'a>(&'a self, conn: &'a mut SqliteConnection, now: OffsetDateTime) -> Replayed<'a>;
}

/// What applying one journaled operation returns. The kernel awaits it inside the writer's
/// transaction, so the application has to name a boxed future: that is the type erasure this
/// boundary requires, as [`WriteCommand`] already does.
pub type Replayed<'a> = BoxFuture<'a, std::result::Result<Outcome, WriteError>>;

/// What applying a journaled operation decided, which its receipt records.
#[derive(Debug)]
pub enum Outcome {
    Succeeded,
    /// Nothing applied, for this reason. The code reaches the operator in the receipt, so it
    /// names no record.
    Rejected(&'static str),
}

#[derive(Clone)]
pub(crate) struct Entry {
    pub(super) id: Uuid,
    sequence: u64,
    // Sequence, not wall time, determines replay order.
    written_at_micros: i64,
    payload: Vec<u8>,
}

impl Entry {
    fn hash(&self) -> [u8; 32] {
        Sha256::digest(&self.payload).into()
    }

    fn admitted(
        self,
        observer: &Arc<dyn WriterObserver>,
        commands: &Arc<dyn Commands>,
    ) -> Admitted {
        let (started, _) = oneshot::channel();
        Admitted {
            command: Box::new(Journaled {
                entry: self,
                commands: commands.clone(),
            }),
            started,
            admitted_at: std::time::Instant::now(),
            active: ActiveGuard::new(observer),
        }
    }
}

/// One journal entry on its way to the writer, with the command set that decodes it.
struct Journaled {
    entry: Entry,
    commands: Arc<dyn Commands>,
}

/// A journaled entry reaches the writer as any other command does, so the writer's
/// dispatch stays free of durable's own handles: [`WriterContext`] carries them.
impl WriteCommand for Journaled {
    fn apply<'a>(self: Box<Self>, cx: &'a mut WriterContext<'_>) -> Applied<'a> {
        Box::pin(execute(cx, *self))
    }

    #[cfg(test)]
    fn durable_operation(&self) -> Option<Uuid> {
        Some(self.entry.id)
    }
}

#[derive(Clone, Serialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Queued,
    Succeeded,
    Rejected,
}

#[derive(Clone, Serialize, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub operation_id: Uuid,
    pub state: State,
    pub error_code: Option<String>,
}

/// Errors returned when submitting a command to the durable journal ([`Producer::submit`]).
#[derive(Debug, thiserror::Error)]
pub enum SubmitError {
    /// Rejected before persisting to the journal because the write queue, appender inbox, or
    /// journal disk quota is full, or shutdown has begun. Nothing was journaled; safe to retry.
    #[error("write queue unavailable")]
    Full,
    /// The operation ID already exists in the journal or `write_operation_receipts` with a
    /// different payload hash (map to HTTP `409 Conflict`).
    #[error("operation ID was already used for different command data")]
    Conflict,
    /// The operation ID is nil, the payload exceeds [`MAX_PAYLOAD`], or [`Commands::decode`]
    /// rejected the payload before journaling.
    #[error("invalid durable operation")]
    Invalid,
    /// Persisting or checking the durable journal/receipts failed. If an append may have
    /// completed before acknowledgment, query [`Producer::status`] or retry with the same
    /// operation ID rather than minting a new one.
    #[error("durable queue unavailable")]
    Storage,
}

pub(crate) enum Message {
    Submit {
        id: Uuid,
        payload: Vec<u8>,
        permit: mpsc::OwnedPermit<Admitted>,
        respond_to: oneshot::Sender<std::result::Result<Receipt, SubmitError>>,
    },
    Completed(Uuid),
    Status {
        id: Uuid,
        respond_to: oneshot::Sender<Option<Receipt>>,
    },
}

type PendingIndex = Arc<std::sync::Mutex<HashMap<Uuid, [u8; 32]>>>;

#[derive(Clone)]
pub struct Producer {
    pub(crate) inbox: mpsc::Sender<Message>,
    queue: mpsc::Sender<Admitted>,
    closed: CancellationToken,
    readers: SqlitePool,
    index: PendingIndex,
    commands: Arc<dyn Commands>,
}

impl Producer {
    pub async fn submit(
        &self,
        id: Uuid,
        payload: Vec<u8>,
    ) -> std::result::Result<Receipt, SubmitError> {
        if id.is_nil() {
            return Err(SubmitError::Invalid);
        }
        // A payload this release cannot decode must never reach the journal: every later start
        // would refuse to replay it.
        self.commands
            .decode(&payload)
            .map_err(|_| SubmitError::Invalid)?;
        let digest: [u8; 32] = Sha256::digest(&payload).into();
        if let Some(receipt) = self.prior(id, digest).await? {
            return Ok(receipt);
        }
        if self.closed.is_cancelled() {
            return Err(SubmitError::Full);
        }
        // This is the SAME capacity reservation used by ordinary mutations. No second executor.
        let permit = match self.queue.clone().try_reserve_owned() {
            Ok(permit) => permit,
            Err(_) => {
                // A completed operation can move from the pending index into SQLite
                // between the reads above. Recheck before reporting backpressure.
                return match store::receipt(&self.readers, id, self.commands.queue())
                    .await
                    .map_err(|error| unavailable(id, &error))?
                {
                    Some((hash, receipt)) if hash == digest => Ok(receipt),
                    Some(_) => Err(SubmitError::Conflict),
                    None => Err(SubmitError::Full),
                };
            }
        };
        let (respond_to, response) = oneshot::channel();
        self.inbox
            .try_send(Message::Submit {
                id,
                payload,
                permit,
                respond_to,
            })
            .map_err(|_| SubmitError::Full)?;
        // Once the append owner has it, cancellation of this future cannot cancel persistence.
        response.await.map_err(|_| SubmitError::Storage)?
    }

    async fn prior(
        &self,
        id: Uuid,
        digest: [u8; 32],
    ) -> std::result::Result<Option<Receipt>, SubmitError> {
        if let Some((hash, receipt)) = store::receipt(&self.readers, id, self.commands.queue())
            .await
            .map_err(|error| unavailable(id, &error))?
        {
            return if hash == digest {
                Ok(Some(receipt))
            } else {
                Err(SubmitError::Conflict)
            };
        }
        let pending = self
            .index
            .lock()
            .map_err(|_| SubmitError::Storage)?
            .get(&id)
            .copied();
        if let Some(hash) = pending {
            return if hash == digest {
                Ok(Some(Receipt {
                    operation_id: id,
                    state: State::Queued,
                    error_code: None,
                }))
            } else {
                Err(SubmitError::Conflict)
            };
        }
        Ok(None)
    }

    pub async fn status(&self, id: Uuid) -> Result<Option<Receipt>> {
        let queue = self.commands.queue();
        if let Some((_, receipt)) = store::receipt(&self.readers, id, queue).await? {
            return Ok(Some(receipt));
        }
        let (respond_to, response) = oneshot::channel();
        self.inbox
            .send(Message::Status { id, respond_to })
            .await
            .map_err(|_| anyhow!("durable queue stopped"))?;
        let pending = response.await.context("durable status reply")?;
        // Completion can race the first read and the append owner's pending lookup.
        if pending.is_some() {
            return Ok(pending);
        }
        Ok(store::receipt(&self.readers, id, queue)
            .await?
            .map(|(_, receipt)| receipt))
    }
}

/// Log why a receipt read failed; the caller only learns that storage was unavailable.
fn unavailable(id: Uuid, error: &sqlx::Error) -> SubmitError {
    tracing::warn!(operation_id = %id, %error, "durable receipt read failed");
    SubmitError::Storage
}

/// A receipt read error that shows the committed durable state is corrupt: the row exists but
/// does not decode. Answering from it could accept a second command under a used ID, so the
/// append owner stops. Every other read error (a saturated or closed read pool, a busy
/// database, I/O) is transient.
fn corrupt(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Protocol(_)
            | sqlx::Error::ColumnDecode { .. }
            | sqlx::Error::ColumnNotFound(_)
            | sqlx::Error::Decode(_)
    )
}

pub(crate) struct Appender {
    journal: journal::Journal,
    pending: Vec<Entry>,
    inbox: mpsc::Receiver<Message>,
    readers: SqlitePool,
    observer: Arc<dyn WriterObserver>,
    capacity: usize,
    index: PendingIndex,
    commands: Arc<dyn Commands>,
}

pub(crate) async fn open(
    path: &std::path::Path,
    capacity: usize,
    queue: mpsc::Sender<Admitted>,
    closed: CancellationToken,
    readers: SqlitePool,
    observer: Arc<dyn WriterObserver>,
    commands: Arc<dyn Commands>,
) -> Result<(Producer, Appender, Vec<Admitted>)> {
    let path = path.to_owned();
    let name = commands.queue();
    let (mut journal, entries) =
        tokio::task::spawn_blocking(move || journal::Journal::open(&path, name)).await??;
    let mut pending = Vec::new();
    let mut ids = HashMap::new();
    for entry in entries {
        commands.decode(&entry.payload)?;
        ensure!(
            ids.insert(entry.id, entry.hash()).is_none(),
            "duplicate operation in journal"
        );
        if let Some((hash, _)) = store::receipt(&readers, entry.id, name).await? {
            ensure!(
                hash == entry.hash(),
                "journal and committed receipt disagree"
            );
        } else {
            pending.push(entry);
        }
    }
    journal.compact(&pending).await?;
    let recovery = pending
        .iter()
        .cloned()
        .map(|entry| entry.admitted(&observer, &commands))
        .collect();
    let (inbox, receive) = mpsc::channel(capacity);
    let index: PendingIndex = Arc::new(std::sync::Mutex::new(
        pending
            .iter()
            .map(|entry| (entry.id, entry.hash()))
            .collect(),
    ));
    Ok((
        Producer {
            inbox,
            queue,
            closed,
            readers: readers.clone(),
            index: index.clone(),
            commands: commands.clone(),
        },
        Appender {
            journal,
            pending,
            inbox: receive,
            readers,
            observer,
            capacity,
            index,
            commands,
        },
        recovery,
    ))
}

impl Appender {
    /// Serve submissions until `stop`, then answer the ones already queued. Err only for faults
    /// that leave the durable state unknown: journal I/O, a poisoned pending index, or a corrupt
    /// receipt. The writer then stops the process. A transient receipt read failure is retried
    /// and, if it persists, refuses only that submission.
    pub(crate) async fn run(mut self, stop: CancellationToken) -> Result<()> {
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => { self.inbox.close(); break; }
                message = self.inbox.recv() => match message {
                    Some(message) => self.handle(message, &stop).await?,
                    None => return Ok(()),
                }
            }
        }
        while let Some(message) = self.inbox.recv().await {
            self.handle(message, &stop).await?;
        }
        Ok(())
    }

    async fn handle(&mut self, message: Message, stop: &CancellationToken) -> Result<()> {
        match message {
            Message::Submit {
                id,
                payload,
                permit,
                respond_to,
            } => {
                self.submit(id, payload, permit, respond_to, stop).await?;
            }
            Message::Completed(id) => {
                self.pending.retain(|entry| entry.id != id);
                self.journal.compact(&self.pending).await?;
                self.index
                    .lock()
                    .map_err(|_| anyhow!("durable pending index poisoned"))?
                    .remove(&id);
            }
            Message::Status { id, respond_to } => {
                let receipt = self
                    .pending
                    .iter()
                    .find(|entry| entry.id == id)
                    .map(|_| Receipt {
                        operation_id: id,
                        state: State::Queued,
                        error_code: None,
                    });
                let _ = respond_to.send(receipt);
            }
        }
        Ok(())
    }

    async fn submit(
        &mut self,
        id: Uuid,
        payload: Vec<u8>,
        permit: mpsc::OwnedPermit<Admitted>,
        respond_to: oneshot::Sender<std::result::Result<Receipt, SubmitError>>,
        stop: &CancellationToken,
    ) -> Result<()> {
        let digest: [u8; 32] = Sha256::digest(&payload).into();
        let prior = if let Some(entry) = self.pending.iter().find(|entry| entry.id == id) {
            Some((
                entry.hash().to_vec(),
                Receipt {
                    operation_id: id,
                    state: State::Queued,
                    error_code: None,
                },
            ))
        } else {
            match self.receipt(id, stop).await? {
                Ok(receipt) => receipt,
                Err(error) => {
                    tracing::error!(operation_id = %id, %error, "durable receipt unreadable; submission refused");
                    let _ = respond_to.send(Err(SubmitError::Storage));
                    return Ok(());
                }
            }
        };
        if let Some((hash, receipt)) = prior {
            let result = if hash == digest {
                Ok(receipt)
            } else {
                Err(SubmitError::Conflict)
            };
            let _ = respond_to.send(result);
            return Ok(());
        }
        if self.pending.len() >= self.capacity || !self.journal.has_room(payload.len())? {
            let _ = respond_to.send(Err(SubmitError::Full));
            return Ok(());
        }
        let entry = self.journal.append(id, payload).await?;
        self.index
            .lock()
            .map_err(|_| anyhow!("durable pending index poisoned"))?
            .insert(id, digest);
        self.pending.push(entry.clone());
        // Persisted BEFORE publishing to the existing mutation channel or returning 202.
        permit.send(entry.admitted(&self.observer, &self.commands));
        let _ = respond_to.send(Ok(Receipt {
            operation_id: id,
            state: State::Queued,
            error_code: None,
        }));
        Ok(())
    }

    /// Read the committed receipt for `id`, retrying a transient failure with backoff. Err when
    /// the receipt is corrupt; Ok(Err) with the last transient error once the retries run out
    /// or `stop` is cancelled, since shutdown answers queued submissions without waiting.
    async fn receipt(
        &self,
        id: Uuid,
        stop: &CancellationToken,
    ) -> Result<std::result::Result<Option<(Vec<u8>, Receipt)>, sqlx::Error>> {
        let mut backoff = Backoff::new(READ_RETRY_BASE, READ_RETRY_CAP, READ_RETRIES);
        loop {
            let error = match store::receipt(&self.readers, id, self.commands.queue()).await {
                Ok(receipt) => return Ok(Ok(receipt)),
                Err(error) if corrupt(&error) => {
                    return Err(anyhow::Error::new(error).context("durable receipt is corrupt"))
                }
                Err(error) => error,
            };
            if stop.is_cancelled() || !backoff.can_retry() {
                return Ok(Err(error));
            }
            let delay = backoff.next_delay();
            tracing::warn!(operation_id = %id, %error, ?delay, "durable receipt read failed; retrying");
            tokio::select! {
                biased;
                () = stop.cancelled() => return Ok(Err(error)),
                () = tokio::time::sleep(delay) => {}
            }
        }
    }
}

/// Attempts a journaled operation gets in its writer turn. Each failed attempt rolled back, so
/// the next starts from the same state; after the last, the operation is rejected.
const ATTEMPTS: u32 = 3;

/// The receipt code of an operation whose every attempt rolled back.
const FAILED: &str = "failed";

/// Run one journaled operation on the writer, then let the append owner compact it once its
/// receipt has committed. Err only when begin, commit, or rollback failed, which is the
/// writer's contract: an operation that keeps failing is rejected and never stops the writer,
/// so replaying it at startup cannot hold up every later write.
async fn execute(cx: &mut WriterContext<'_>, journaled: Journaled) -> Result<()> {
    let id = journaled.entry.id;
    if !apply(cx, journaled).await? {
        return Ok(());
    }
    if cx.appender().send(Message::Completed(id)).await.is_err() && !cx.admission_closed() {
        return Err(anyhow!("durable append owner stopped"));
    }
    Ok(())
}

/// Apply `entry`, retrying an attempt that rolled back, and reject it with [`FAILED`] once
/// every attempt has. Returns whether its receipt committed; when even the rejection rolls
/// back, the journal keeps the entry for the next start.
async fn apply(cx: &mut WriterContext<'_>, journaled: Journaled) -> Result<bool> {
    let Journaled { entry, commands } = journaled;
    let queue = commands.queue();
    let operation = commands.decode(&entry.payload)?;
    for attempt in 1..=ATTEMPTS {
        let now = cx.now();
        match transaction(cx, async |conn| {
            store::apply(conn, &entry, operation.as_ref(), now, queue).await
        })
        .await?
        {
            Ok(()) => return Ok(true),
            Err(error) => {
                tracing::warn!(operation_id = %entry.id, attempt, %error, "durable operation rolled back");
            }
        }
    }
    let now = cx.now();
    match transaction(cx, async |conn| {
        store::reject(conn, &entry, FAILED, now, queue).await
    })
    .await?
    {
        Ok(()) => Ok(true),
        Err(error) => {
            tracing::error!(
                operation_id = %entry.id,
                %error,
                "durable operation rejection rolled back; the journal keeps it for the next start"
            );
            Ok(false)
        }
    }
}

/// One transaction on the writer's connection: Err when the connection is unusable, otherwise
/// what `apply` returned once its changes committed or rolled back.
async fn transaction(
    cx: &mut WriterContext<'_>,
    apply: impl AsyncFnOnce(&mut SqliteConnection) -> std::result::Result<(), WriteError>,
) -> Result<std::result::Result<(), WriteError>> {
    let (respond_to, response) = oneshot::channel();
    transact(cx, respond_to, apply).await?;
    response.await.context("durable transaction reply")
}

/// The command set tests inject to exercise the queue, the journal, and receipts without
/// naming an application command. A payload is opaque bytes, and applying one records those
/// bytes in `durable_test_applications`: a committed effect a test can count, which fails
/// while that table is absent, as a command whose every attempt rolls back does.
#[cfg(any(test, feature = "test-support"))]
struct TestCommands;

/// [`TestCommands`], for tests that open a database with a durable queue.
#[cfg(any(test, feature = "test-support"))]
pub fn test_commands() -> Arc<dyn Commands> {
    Arc::new(TestCommands)
}

/// The table [`TestCommands`] records an application in. A test that wants applications to commit
/// creates it first, and the CHECK lets one make every attempt at an operation roll back, as a
/// command that always fails does.
#[cfg(test)]
pub(super) const APPLICATIONS: &str =
    "CREATE TABLE durable_test_applications(payload BLOB NOT NULL CHECK(payload <> x'00'))";

/// The one payload [`APPLICATIONS`] refuses, so applying it always rolls back.
#[cfg(test)]
pub(super) const REFUSED: &[u8] = &[0];

/// The queue [`TestCommands`] owns. The kernel names no queue of its own, so its tests name
/// one here exactly as an application does.
#[cfg(any(test, feature = "test-support"))]
pub(super) const TEST_QUEUE: &str = "test";

#[cfg(any(test, feature = "test-support"))]
impl Commands for TestCommands {
    fn queue(&self) -> &'static str {
        TEST_QUEUE
    }

    fn decode(&self, payload: &[u8]) -> Result<Box<dyn Operation>> {
        ensure!(!payload.is_empty(), "empty test command");
        Ok(Box::new(TestOperation(payload.to_vec())))
    }
}

#[cfg(any(test, feature = "test-support"))]
struct TestOperation(Vec<u8>);

#[cfg(any(test, feature = "test-support"))]
impl Operation for TestOperation {
    fn apply<'a>(&'a self, conn: &'a mut SqliteConnection, _now: OffsetDateTime) -> Replayed<'a> {
        Box::pin(async move {
            sqlx::query("INSERT INTO durable_test_applications(payload) VALUES(?)")
                .bind(self.0.as_slice())
                .execute(conn)
                .await?;
            Ok(Outcome::Succeeded)
        })
    }
}

#[cfg(test)]
#[path = "../../tests/internal/durable/mod.rs"]
mod tests;
