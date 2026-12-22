//! Generic synchronous durable command engine built on [`SoleWriter`] and the `SOLEWQ01` journal.
//!
//! Works with **any** single-writer resource `T` (`redb`, LMDB, DuckDB, custom transactional file
//! stores, in-memory state machines with persisted receipts, or `rusqlite`) under
//! `--no-default-features --features durable` — with zero `sqlx`, `tokio`, `rusqlite`, `anyhow`,
//! `thiserror`, `tracing`, or `unsafe` dependencies.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    path::Path,
    sync::{Arc, Condvar, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

#[cfg(any(test, feature = "test-support"))]
use std::path::PathBuf;

use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    core::{
        reply_channel, QueuePermit, QueueTask, ReplySender, ShutdownError, SoleWriter, SpawnError,
        WriteContext, WriterHandle, WriterOptions,
    },
    WriterObserver,
};

use super::{
    backoff::Backoff, journal::Journal, Entry, ATTEMPTS, FAILED, READ_RETRIES, READ_RETRY_BASE,
    READ_RETRY_CAP,
};

mod typed;
pub use typed::{DurableHandler, DurableWriter, TypedProducer};

pub use super::{DurableError, Outcome, Receipt, State, SubmitError, MAX_PAYLOAD};

/// Boxed thread-safe error used across durable trait boundaries.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Refuse a schema or storage rollback while any journal under `base_path`'s `.queues` directory
/// still holds uncommitted bytes.
pub fn ensure_rollback_safe(base_path: &Path) -> Result<(), DurableError> {
    super::ensure_rollback_safe_sync(base_path)
}

/// The private `.queues` directory for `base_path`, exposed under `test-support` for rollback
/// and journal-layout tests.
#[cfg(any(test, feature = "test-support"))]
pub fn directory(base_path: &Path) -> Result<PathBuf, DurableError> {
    super::queue_directory(base_path)
}

/// Path to `queue`'s `.wal` journal file under `base_path`, exposed under `test-support` so
/// tests can inspect or inject journal bytes without spelling the internal layout.
#[cfg(any(test, feature = "test-support"))]
pub fn journal_path(base_path: &Path, queue: &str) -> Result<PathBuf, DurableError> {
    Ok(super::queue_directory(base_path)?.join(format!("{queue}.wal")))
}

/// Failure reading a persisted receipt from [`ReceiptReader`].
#[derive(Debug)]
pub enum ReceiptReadError {
    /// Transient storage/pool failure: retried with exponential backoff, refusing only the
    /// affected submission if retries are exhausted.
    Transient(BoxError),
    /// Committed receipt data is corrupt or undecodable: fails closed and stops the durable
    /// appender and writer so a duplicate operation can never be accepted under a used ID.
    Corrupt(BoxError),
}

impl fmt::Display for ReceiptReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transient(err) => write!(f, "transient receipt read error: {err}"),
            Self::Corrupt(err) => write!(f, "corrupt durable receipt: {err}"),
        }
    }
}

impl std::error::Error for ReceiptReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transient(err) | Self::Corrupt(err) => Some(err.as_ref()),
        }
    }
}

/// Reads previously committed receipts by `(operation_id, queue)` for idempotency and conflict
/// detection before journaling new commands.
pub trait ReceiptReader: Send + Sync + 'static {
    /// Return `Ok(Some((payload_hash, receipt)))` if a receipt exists for `(id, queue)`,
    /// `Ok(None)` if not yet committed, or [`ReceiptReadError`].
    fn receipt(
        &self,
        id: Uuid,
        queue: &str,
    ) -> Result<Option<(Vec<u8>, Receipt)>, ReceiptReadError>;
}

/// Failure returned by [`DurableExecutor::apply`] or [`DurableExecutor::reject`].
#[derive(Debug)]
pub enum ApplyError {
    /// The attempt rolled back cleanly; the writer may retry (up to 3 attempts) and then record
    /// a `"failed"` rejection receipt without stopping the writer.
    Retryable(BoxError),
    /// The underlying resource is unusable; stops the writer immediately and surfaces via
    /// [`ShutdownError::Fatal`].
    Fatal(BoxError),
}

impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Retryable(err) => write!(f, "retryable durable operation error: {err}"),
            Self::Fatal(err) => write!(f, "fatal durable operation error: {err}"),
        }
    }
}

impl std::error::Error for ApplyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Retryable(err) | Self::Fatal(err) => Some(err.as_ref()),
        }
    }
}

/// Metadata passed to [`DurableExecutor`] for each journaled command turn.
#[derive(Debug, Clone, Copy)]
pub struct EntryMeta<'a> {
    pub id: Uuid,
    pub queue: &'a str,
    pub payload_hash: &'a [u8; 32],
    pub now: SystemTime,
}

/// Message codec injected at [`open`] so journal replay can decode persisted payloads before
/// higher-level domain services exist.
pub trait DurableCodec: Send + Sync + 'static {
    type Operation: Send + Sync + ?Sized;

    /// Persistent queue name used for `<queue>.wal`, `<queue>.lock`, and receipt rows.
    fn queue(&self) -> &'static str;

    /// Decode `payload` into a domain operation, or return an error if invalid/unknown.
    fn decode(&self, payload: &[u8]) -> Result<Box<Self::Operation>, BoxError>;
}

/// Applies decoded journaled operations (and records final receipts) on the sole writer thread.
pub trait DurableExecutor<T, Op: ?Sized>: Send + Sync + 'static {
    /// Apply `operation` and persist its receipt atomically on `cx.resource()`.
    fn apply(
        &self,
        cx: &mut WriteContext<'_, T>,
        meta: EntryMeta<'_>,
        operation: &Op,
    ) -> Result<(), ApplyError>;

    /// Persist a rejection receipt with error `code` after every retryable apply attempt rolled
    /// back.
    fn reject(
        &self,
        cx: &mut WriteContext<'_, T>,
        meta: EntryMeta<'_>,
        code: &'static str,
    ) -> Result<(), ApplyError>;
}

/// Failure returned by [`open`] or [`open_simple`].
#[derive(Debug)]
pub enum DurableOpenError {
    Journal(DurableError),
    Receipt(ReceiptReadError),
    Spawn(SpawnError),
    Invalid(String),
}

impl fmt::Display for DurableOpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Journal(err) => write!(f, "durable journal error: {err}"),
            Self::Receipt(err) => write!(f, "durable receipt check failed: {err}"),
            Self::Spawn(err) => write!(f, "failed to spawn durable writer: {err}"),
            Self::Invalid(msg) => write!(f, "invalid durable journal state: {msg}"),
        }
    }
}

impl std::error::Error for DurableOpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Journal(err) => Some(err),
            Self::Receipt(err) => Some(err),
            Self::Spawn(err) => Some(err),
            Self::Invalid(_) => None,
        }
    }
}

impl From<DurableError> for DurableOpenError {
    fn from(err: DurableError) -> Self {
        Self::Journal(err)
    }
}

impl From<ReceiptReadError> for DurableOpenError {
    fn from(err: ReceiptReadError) -> Self {
        Self::Receipt(err)
    }
}

impl From<SpawnError> for DurableOpenError {
    fn from(err: SpawnError) -> Self {
        Self::Spawn(err)
    }
}

type PendingIndex = Arc<Mutex<HashMap<Uuid, [u8; 32]>>>;

enum Message<T> {
    Submit {
        id: Uuid,
        payload: Vec<u8>,
        permit: QueuePermit<T>,
        respond_to: ReplySender<Result<Receipt, SubmitError>>,
    },
    Completed(Uuid),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AppenderMode {
    Running,
    Draining,
    Aborted,
    Exited { graceful: bool },
}

struct InboxState<T> {
    capacity: usize,
    pending_submits: usize,
    mode: AppenderMode,
    writer_done: bool,
    messages: VecDeque<Message<T>>,
}

impl<T> InboxState<T> {
    fn submit_rejection(&self) -> Option<SubmitError> {
        match self.mode {
            AppenderMode::Exited { graceful: false } => Some(SubmitError::Storage),
            AppenderMode::Running if !self.writer_done => None,
            _ => Some(SubmitError::Full),
        }
    }

    fn accepts_control(&self) -> bool {
        matches!(self.mode, AppenderMode::Running | AppenderMode::Draining)
    }

    fn stop_backoff(&self) -> bool {
        self.mode != AppenderMode::Running || self.writer_done
    }
}

struct Inbox<T> {
    state: Mutex<InboxState<T>>,
    cvar: Condvar,
}

enum NextMessage<T> {
    Message(Message<T>),
    Shutdown,
    Aborted,
}

impl<T> Inbox<T> {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(InboxState {
                capacity,
                pending_submits: 0,
                mode: AppenderMode::Running,
                writer_done: false,
                messages: VecDeque::with_capacity(capacity.min(1024)),
            }),
            cvar: Condvar::new(),
        })
    }

    fn is_graceful_shutdown(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        matches!(
            state.mode,
            AppenderMode::Draining | AppenderMode::Exited { graceful: true }
        )
    }

    fn submit_rejection(&self) -> Option<SubmitError> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.submit_rejection()
    }

    fn is_writer_done(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .writer_done
    }

    fn try_send_submit(
        &self,
        id: Uuid,
        payload: Vec<u8>,
        permit: QueuePermit<T>,
        respond_to: ReplySender<Result<Receipt, SubmitError>>,
    ) -> Result<(), SubmitError> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(err) = state.submit_rejection() {
            return Err(err);
        }
        if state.pending_submits >= state.capacity {
            return Err(SubmitError::Full);
        }
        state.pending_submits += 1;
        state.messages.push_back(Message::Submit {
            id,
            payload,
            permit,
            respond_to,
        });
        self.cvar.notify_one();
        Ok(())
    }

    fn accepts_control(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .accepts_control()
    }

    fn should_stop_backoff(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stop_backoff()
    }

    fn send_completed(&self, id: Uuid) -> Result<(), ()> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.accepts_control() {
            return Err(());
        }
        state.messages.push_back(Message::Completed(id));
        self.cvar.notify_one();
        Ok(())
    }

    fn next_message(&self) -> NextMessage<T> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if state.mode == AppenderMode::Aborted {
                return NextMessage::Aborted;
            }
            if let Some(msg) = state.messages.pop_front() {
                if matches!(msg, Message::Submit { .. }) {
                    state.pending_submits = state.pending_submits.saturating_sub(1);
                }
                return NextMessage::Message(msg);
            }
            if state.writer_done {
                return NextMessage::Shutdown;
            }
            state = self.cvar.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Sleep up to `delay`, returning `false` immediately if shutdown or abort begins.
    fn wait_backoff(&self, delay: Duration) -> bool {
        let deadline = Instant::now().checked_add(delay);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if state.stop_backoff() {
                return false;
            }
            let Some(deadline) = deadline else {
                state = self.cvar.wait(state).unwrap_or_else(|e| e.into_inner());
                continue;
            };
            let Some(remaining) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return true;
            };
            let (guard, _) = self
                .cvar
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner());
            state = guard;
        }
    }

    fn mark_writer_done(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.writer_done = true;
        self.cvar.notify_all();
    }

    fn mark_appender_exited(&self, graceful: bool) {
        let dropped = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.mode = AppenderMode::Exited { graceful };
            self.cvar.notify_all();
            std::mem::take(&mut state.messages)
        };
        drop(dropped);
    }
}

trait InboxControl: Send + Sync {
    fn stop_submissions(&self);
    fn abort(&self);
}

impl<T: Send + 'static> InboxControl for Inbox<T> {
    fn stop_submissions(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.mode == AppenderMode::Running {
            state.mode = AppenderMode::Draining;
        }
        self.cvar.notify_all();
    }

    fn abort(&self) {
        let dropped = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.mode = AppenderMode::Aborted;
            self.cvar.notify_all();
            std::mem::take(&mut state.messages)
        };
        drop(dropped);
    }
}

trait ProducerBackend: Send + Sync {
    fn submit(&self, id: Uuid, payload: Vec<u8>) -> Result<Receipt, SubmitError>;
    fn status(&self, id: Uuid) -> Result<Option<Receipt>, DurableError>;
}

struct ProducerInner<T, C, R> {
    inbox: Arc<Inbox<T>>,
    writer: SoleWriter<T>,
    receipts: Arc<R>,
    index: PendingIndex,
    commands: Arc<C>,
}

impl<T, C, R> ProducerInner<T, C, R>
where
    T: Send + 'static,
    C: DurableCodec,
    R: ReceiptReader,
{
    fn fail_closed_on_corrupt(&self) {
        self.inbox.mark_appender_exited(false);
        self.writer.close_admission();
    }

    fn read_receipt_for_submit(&self, id: Uuid) -> Result<Option<(Vec<u8>, Receipt)>, SubmitError> {
        match self.receipts.receipt(id, self.commands.queue()) {
            Ok(receipt) => Ok(receipt),
            Err(ReceiptReadError::Corrupt(_)) => {
                self.fail_closed_on_corrupt();
                Err(SubmitError::Storage)
            }
            Err(ReceiptReadError::Transient(_)) => Err(SubmitError::Storage),
        }
    }

    fn read_receipt_for_status(
        &self,
        id: Uuid,
    ) -> Result<Option<(Vec<u8>, Receipt)>, DurableError> {
        match self.receipts.receipt(id, self.commands.queue()) {
            Ok(receipt) => Ok(receipt),
            Err(ReceiptReadError::Corrupt(err)) => {
                self.fail_closed_on_corrupt();
                Err(DurableError::with_source(
                    "durable receipt is corrupt",
                    ReceiptReadError::Corrupt(err),
                ))
            }
            Err(err) => Err(DurableError::with_source(
                "durable receipt read failed",
                err,
            )),
        }
    }

    fn prior(&self, id: Uuid, digest: [u8; 32]) -> Result<Option<Receipt>, SubmitError> {
        if let Some((hash, receipt)) = self.read_receipt_for_submit(id)? {
            return if hash.as_slice() == digest {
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
}

impl<T, C, R> ProducerBackend for ProducerInner<T, C, R>
where
    T: Send + 'static,
    C: DurableCodec,
    R: ReceiptReader,
{
    fn submit(&self, id: Uuid, payload: Vec<u8>) -> Result<Receipt, SubmitError> {
        if id.is_nil() || payload.len() > MAX_PAYLOAD {
            return Err(SubmitError::Invalid);
        }
        self.commands
            .decode(&payload)
            .map_err(|_| SubmitError::Invalid)?;
        let digest: [u8; 32] = Sha256::digest(&payload).into();
        if let Some(receipt) = self.prior(id, digest)? {
            return Ok(receipt);
        }
        if let Some(err) = self.inbox.submit_rejection() {
            return Err(err);
        }
        let permit = match self.writer.try_reserve_permit() {
            Some(permit) => permit,
            None => {
                // Completion can race between the reads above and reservation; recheck before
                // reporting backpressure.
                return match self.read_receipt_for_submit(id)? {
                    Some((hash, receipt)) if hash.as_slice() == digest => Ok(receipt),
                    Some(_) => Err(SubmitError::Conflict),
                    None => Err(SubmitError::Full),
                };
            }
        };
        let (respond_to, response) = reply_channel();
        self.inbox
            .try_send_submit(id, payload, permit, respond_to)?;
        response.recv().map_err(|_| SubmitError::Storage)?
    }

    fn status(&self, id: Uuid) -> Result<Option<Receipt>, DurableError> {
        if let Some((_, receipt)) = self.read_receipt_for_status(id)? {
            return Ok(Some(receipt));
        }
        if !self.inbox.accepts_control() {
            return Err(DurableError::msg("durable queue stopped"));
        }
        let queued = self
            .index
            .lock()
            .map_err(|_| DurableError::msg("durable pending index poisoned"))?
            .contains_key(&id);
        if queued {
            return Ok(Some(Receipt {
                operation_id: id,
                state: State::Queued,
                error_code: None,
            }));
        }
        // Completion commits the receipt before removing `id` from `index`; recheck committed
        // receipts to close the race between the first lookup and `index` lookup.
        Ok(self
            .read_receipt_for_status(id)?
            .map(|(_, receipt)| receipt))
    }
}

/// Cloneable producer handle for submitting idempotent durable operations and querying receipts.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<dyn ProducerBackend>,
    queue: &'static str,
}

impl Producer {
    /// Persist `payload` under operation `id` in the durable journal and admit it to the shared
    /// writer queue.
    ///
    /// Submitting the same `(id, payload)` again returns the existing receipt idempotently;
    /// reusing `id` with different bytes returns [`SubmitError::Conflict`].
    pub fn submit(&self, id: Uuid, payload: Vec<u8>) -> Result<Receipt, SubmitError> {
        self.inner.submit(id, payload)
    }

    /// Look up the latest known [`Receipt`] for `id` (committed or queued in the journal).
    pub fn status(&self, id: Uuid) -> Result<Option<Receipt>, DurableError> {
        self.inner.status(id)
    }
}

impl fmt::Debug for Producer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer")
            .field("queue", &self.queue)
            .finish_non_exhaustive()
    }
}

/// Lifecycle owner for both the [`SoleWriter`] thread and the durable journal appender thread.
pub struct DurableHandle<Out = ()> {
    inbox: Arc<dyn InboxControl>,
    writer: Option<WriterHandle<Out>>,
    appender: Option<JoinHandle<Result<(), ShutdownError>>>,
}

impl<Out> DurableHandle<Out> {
    /// Stop admitting new submissions and ordinary writes immediately without blocking.
    pub fn close_admission(&self) {
        self.inbox.stop_submissions();
        if let Some(writer) = &self.writer {
            writer.close_admission();
        }
    }

    /// Gracefully stop submissions, drain all journaled and admitted writes, compact completed
    /// journal entries, run `on_shutdown`, and join both the writer and appender threads.
    pub fn shutdown(mut self) -> Result<Out, ShutdownError> {
        self.inbox.stop_submissions();
        let writer = self
            .writer
            .take()
            .expect("durable handle already shut down");
        let appender = self
            .appender
            .take()
            .expect("durable handle already shut down");
        let writer_res = writer.shutdown();
        let appender_res = match appender.join() {
            Ok(res) => res,
            Err(_) => Err(ShutdownError::Panicked),
        };
        match (appender_res, writer_res) {
            (Err(appender_err), _) => Err(appender_err),
            (Ok(()), res) => res,
        }
    }

    /// Returns `true` once both the writer thread and the durable appender thread have exited.
    pub fn is_finished(&self) -> bool {
        self.writer.as_ref().is_none_or(WriterHandle::is_finished)
            && self.appender.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Abort both the appender and writer threads immediately without draining, joining both so
    /// all resources (including the journal lock file) are released on return.
    #[cfg(any(test, feature = "test-support"))]
    pub fn abort_for_test(mut self) {
        self.inbox.abort();
        if let Some(writer) = self.writer.take() {
            writer.abort_for_test();
        }
        if let Some(appender) = self.appender.take() {
            let _ = appender.join();
        }
    }
}

impl<Out> Drop for DurableHandle<Out> {
    fn drop(&mut self) {
        if self.writer.is_some() {
            self.inbox.abort();
            // Dropping `self.writer` aborts the writer queue non-blockingly.
            let _ = self.writer.take();
            let _ = self.appender.take();
        }
    }
}

impl<Out> fmt::Debug for DurableHandle<Out> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableHandle")
            .field("finished", &self.is_finished())
            .finish_non_exhaustive()
    }
}

struct WriterDoneGuard<T> {
    inbox: Arc<Inbox<T>>,
}

impl<T> Drop for WriterDoneGuard<T> {
    fn drop(&mut self) {
        self.inbox.mark_writer_done();
    }
}

struct AppenderExitGuard<T: Send + 'static> {
    inbox: Arc<Inbox<T>>,
    writer: SoleWriter<T>,
    abnormal: bool,
}

impl<T: Send + 'static> Drop for AppenderExitGuard<T> {
    fn drop(&mut self) {
        self.inbox.mark_appender_exited(!self.abnormal);
        if self.abnormal {
            self.writer.close_admission();
        }
    }
}

struct JournaledCommand<T, C, E> {
    entry: Entry,
    commands: Arc<C>,
    executor: Arc<E>,
    inbox: Arc<Inbox<T>>,
}

impl<T, C, E> QueueTask<T> for JournaledCommand<T, C, E>
where
    T: Send + 'static,
    C: DurableCodec,
    E: DurableExecutor<T, C::Operation>,
{
    fn execute(self: Box<Self>, cx: &mut WriteContext<'_, T>) -> Result<(), BoxError> {
        let Self {
            entry,
            commands,
            executor,
            inbox,
        } = *self;
        let queue = commands.queue();
        let operation = commands.decode(&entry.payload)?;
        let digest = entry.hash();
        let mut committed = false;

        for _attempt in 1..=ATTEMPTS {
            let meta = EntryMeta {
                id: entry.id,
                queue,
                payload_hash: &digest,
                now: cx.now(),
            };
            match executor.apply(cx, meta, operation.as_ref()) {
                Ok(()) => {
                    committed = true;
                    break;
                }
                Err(ApplyError::Retryable(_)) => {}
                Err(ApplyError::Fatal(err)) => return Err(err),
            }
        }

        if !committed {
            let meta = EntryMeta {
                id: entry.id,
                queue,
                payload_hash: &digest,
                now: cx.now(),
            };
            match executor.reject(cx, meta, FAILED) {
                Ok(()) => {}
                Err(ApplyError::Retryable(_)) => return Ok(()),
                Err(ApplyError::Fatal(err)) => return Err(err),
            }
        }

        if inbox.send_completed(entry.id).is_err() && !inbox.is_graceful_shutdown() {
            return Err(Box::new(DurableError::msg("durable append owner stopped")));
        }
        Ok(())
    }
}

struct Appender<T, C, E, R> {
    journal: Journal,
    pending: Vec<Entry>,
    inbox: Arc<Inbox<T>>,
    receipts: Arc<R>,
    observer: Arc<dyn WriterObserver>,
    capacity: usize,
    index: PendingIndex,
    commands: Arc<C>,
    executor: Arc<E>,
}

impl<T, C, E, R> Appender<T, C, E, R>
where
    T: Send + 'static,
    C: DurableCodec,
    E: DurableExecutor<T, C::Operation>,
    R: ReceiptReader,
{
    fn run(mut self) -> Result<(), ShutdownError> {
        loop {
            match self.inbox.next_message() {
                NextMessage::Message(msg) => {
                    self.handle(msg).map_err(ShutdownError::Fatal)?;
                }
                NextMessage::Shutdown | NextMessage::Aborted => {
                    return Ok(());
                }
            }
        }
    }

    fn handle(&mut self, message: Message<T>) -> Result<(), BoxError> {
        match message {
            Message::Submit {
                id,
                payload,
                permit,
                respond_to,
            } => self.submit(id, payload, permit, respond_to)?,
            Message::Completed(id) => {
                let before = self.pending.len();
                self.pending.retain(|entry| entry.id != id);
                if self.pending.len() != before {
                    self.journal.compact_sync(&self.pending)?;
                }
                self.index
                    .lock()
                    .map_err(|_| DurableError::msg("durable pending index poisoned"))?
                    .remove(&id);
            }
        }
        Ok(())
    }

    fn submit(
        &mut self,
        id: Uuid,
        payload: Vec<u8>,
        permit: QueuePermit<T>,
        respond_to: ReplySender<Result<Receipt, SubmitError>>,
    ) -> Result<(), BoxError> {
        if self.inbox.is_writer_done() {
            let _ = respond_to.send(Err(SubmitError::Storage));
            return Ok(());
        }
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
            match self.read_receipt_with_backoff(id)? {
                ReceiptLookup::Found(receipt) => receipt,
                ReceiptLookup::Unavailable => {
                    let _ = respond_to.send(Err(SubmitError::Storage));
                    return Ok(());
                }
            }
        };
        if let Some((hash, receipt)) = prior {
            let result = if hash.as_slice() == digest {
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
        let entry = self.journal.append_sync(id, payload)?;
        self.index
            .lock()
            .map_err(|_| DurableError::msg("durable pending index poisoned"))?
            .insert(id, digest);
        self.pending.push(entry.clone());
        let cmd: Box<dyn QueueTask<T>> = Box::new(JournaledCommand {
            entry,
            commands: Arc::clone(&self.commands),
            executor: Arc::clone(&self.executor),
            inbox: Arc::clone(&self.inbox),
        });
        permit.send(cmd, &self.observer);
        let _ = respond_to.send(Ok(Receipt {
            operation_id: id,
            state: State::Queued,
            error_code: None,
        }));
        Ok(())
    }

    fn read_receipt_with_backoff(&self, id: Uuid) -> Result<ReceiptLookup, BoxError> {
        let mut backoff = Backoff::new(READ_RETRY_BASE, READ_RETRY_CAP, READ_RETRIES);
        let queue = self.commands.queue();
        loop {
            match self.receipts.receipt(id, queue) {
                Ok(receipt) => return Ok(ReceiptLookup::Found(receipt)),
                Err(ReceiptReadError::Corrupt(err)) => {
                    return Err(Box::new(ReceiptReadError::Corrupt(err)));
                }
                Err(ReceiptReadError::Transient(_)) => {}
            }
            if self.inbox.should_stop_backoff() || !backoff.can_retry() {
                return Ok(ReceiptLookup::Unavailable);
            }
            let delay = backoff.next_delay();
            if !self.inbox.wait_backoff(delay) {
                return Ok(ReceiptLookup::Unavailable);
            }
        }
    }
}

enum ReceiptLookup {
    Found(Option<(Vec<u8>, Receipt)>),
    Unavailable,
}

/// Open a durable command journal under `journal_base_path`, replay any uncompacted entries
/// before newly admitted writes, and spawn both the sole writer thread and durable appender
/// thread.
///
/// Calls `on_shutdown(resource)` on the writer thread after all admitted and journaled commands
/// drain during [`DurableHandle::shutdown`].
pub fn open<T, C, E, R, F, Out>(
    journal_base_path: &Path,
    resource: T,
    options: WriterOptions,
    receipts: Arc<R>,
    commands: Arc<C>,
    executor: Arc<E>,
    on_shutdown: F,
) -> Result<(SoleWriter<T>, Producer, DurableHandle<Out>), DurableOpenError>
where
    T: Send + 'static,
    C: DurableCodec,
    E: DurableExecutor<T, C::Operation>,
    R: ReceiptReader,
    F: FnOnce(T) -> Result<Out, BoxError> + Send + 'static,
    Out: Send + 'static,
{
    if options.capacity == 0 {
        return Err(DurableOpenError::Spawn(SpawnError::InvalidCapacity));
    }
    let queue_name = commands.queue();
    let (mut journal, entries) = Journal::open(journal_base_path, queue_name)?;
    let mut pending = Vec::new();
    let mut seen = HashMap::new();
    for entry in entries {
        commands.decode(&entry.payload).map_err(|err| {
            DurableOpenError::Invalid(format!("undecodable journal entry: {err}"))
        })?;
        let digest = entry.hash();
        if seen.insert(entry.id, digest).is_some() {
            return Err(DurableOpenError::Invalid(
                "duplicate operation in journal".into(),
            ));
        }
        if let Some((hash, _)) = receipts.receipt(entry.id, queue_name)? {
            if hash.as_slice() != digest {
                return Err(DurableOpenError::Invalid(
                    "journal and committed receipt disagree".into(),
                ));
            }
        } else {
            pending.push(entry);
        }
    }
    journal.compact_sync(&pending)?;

    let capacity = options.capacity;
    let observer = Arc::clone(&options.observer);
    let inbox = Inbox::<T>::new(capacity);
    let index: PendingIndex = Arc::new(Mutex::new(
        pending
            .iter()
            .map(|entry| (entry.id, entry.hash()))
            .collect(),
    ));

    let recovery: Vec<Box<dyn QueueTask<T>>> = pending
        .iter()
        .cloned()
        .map(|entry| -> Box<dyn QueueTask<T>> {
            Box::new(JournaledCommand {
                entry,
                commands: Arc::clone(&commands),
                executor: Arc::clone(&executor),
                inbox: Arc::clone(&inbox),
            })
        })
        .collect();

    let done_guard = WriterDoneGuard {
        inbox: Arc::clone(&inbox),
    };
    let (writer, writer_handle) =
        SoleWriter::spawn_with_recovery(resource, options, recovery, move |resource| {
            let _done = done_guard;
            on_shutdown(resource)
        })?;

    let appender = Appender {
        journal,
        pending,
        inbox: Arc::clone(&inbox),
        receipts: Arc::clone(&receipts),
        observer,
        capacity,
        index: Arc::clone(&index),
        commands: Arc::clone(&commands),
        executor,
    };
    let appender_writer = writer.clone();
    let appender_inbox = Arc::clone(&inbox);
    let appender_join = match thread::Builder::new()
        .name("sole-writer-durable".into())
        .spawn(move || {
            let mut exit_guard = AppenderExitGuard {
                inbox: appender_inbox,
                writer: appender_writer,
                abnormal: true,
            };
            let result = appender.run();
            if result.is_ok() {
                exit_guard.abnormal = false;
            }
            result
        }) {
        Ok(join) => join,
        Err(err) => {
            inbox.abort();
            writer_handle.abort_and_join();
            return Err(DurableOpenError::Spawn(SpawnError::Io(err)));
        }
    };

    let producer = Producer {
        inner: Arc::new(ProducerInner {
            inbox: Arc::clone(&inbox),
            writer: writer.clone(),
            receipts,
            index,
            commands,
        }),
        queue: queue_name,
    };
    let handle = DurableHandle {
        inbox: inbox as Arc<dyn InboxControl>,
        writer: Some(writer_handle),
        appender: Some(appender_join),
    };
    Ok((writer, producer, handle))
}

/// Convenience wrapper around [`open`] that returns the owned resource `T` on
/// [`DurableHandle::shutdown`].
pub fn open_simple<T, C, E, R>(
    journal_base_path: &Path,
    resource: T,
    options: WriterOptions,
    receipts: Arc<R>,
    commands: Arc<C>,
    executor: Arc<E>,
) -> Result<(SoleWriter<T>, Producer, DurableHandle<T>), DurableOpenError>
where
    T: Send + 'static,
    C: DurableCodec,
    E: DurableExecutor<T, C::Operation>,
    R: ReceiptReader,
{
    open(
        journal_base_path,
        resource,
        options,
        receipts,
        commands,
        executor,
        Ok,
    )
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use tempfile::TempDir;

    use super::*;
    use crate::NoopObserver;

    struct DummyCommands;
    impl DurableCodec for DummyCommands {
        type Operation = [u8];
        fn queue(&self) -> &'static str {
            "unit"
        }
        fn decode(&self, payload: &[u8]) -> Result<Box<[u8]>, BoxError> {
            Ok(payload.to_vec().into_boxed_slice())
        }
    }

    struct NoopExecutor;
    impl DurableExecutor<Vec<Vec<u8>>, [u8]> for NoopExecutor {
        fn apply(
            &self,
            cx: &mut WriteContext<'_, Vec<Vec<u8>>>,
            _meta: EntryMeta<'_>,
            operation: &[u8],
        ) -> Result<(), ApplyError> {
            cx.resource().push(operation.to_vec());
            Ok(())
        }
        fn reject(
            &self,
            _cx: &mut WriteContext<'_, Vec<Vec<u8>>>,
            _meta: EntryMeta<'_>,
            _code: &'static str,
        ) -> Result<(), ApplyError> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct MapReceipts(Mutex<HashMap<Uuid, (Vec<u8>, Receipt)>>);
    impl ReceiptReader for MapReceipts {
        fn receipt(
            &self,
            id: Uuid,
            _queue: &str,
        ) -> Result<Option<(Vec<u8>, Receipt)>, ReceiptReadError> {
            Ok(self.0.lock().unwrap().get(&id).cloned())
        }
    }

    #[test]
    fn inbox_state_transitions_capacity_control_and_backoff_wakeup() {
        let (writer, handle) = SoleWriter::spawn(0u32, WriterOptions::new(4)).unwrap();
        let inbox = Inbox::<u32>::new(2);

        // Initial running state.
        assert!(!inbox.is_graceful_shutdown());
        assert!(!inbox.is_writer_done());
        assert!(inbox.submit_rejection().is_none());

        // Fill submit capacity (2) so `pending_submits += 1` and `>= capacity` are exercised.
        let p1 = writer.try_reserve_permit().unwrap();
        let p2 = writer.try_reserve_permit().unwrap();
        let p3 = writer.try_reserve_permit().unwrap();
        let (tx1, _rx1) = reply_channel();
        let (tx2, _rx2) = reply_channel();
        let (tx3, _rx3) = reply_channel();
        assert!(inbox
            .try_send_submit(Uuid::new_v4(), vec![1], p1, tx1)
            .is_ok());
        assert!(inbox
            .try_send_submit(Uuid::new_v4(), vec![2], p2, tx2)
            .is_ok());
        assert!(matches!(
            inbox.try_send_submit(Uuid::new_v4(), vec![3], p3, tx3),
            Err(SubmitError::Full)
        ));

        // Popping one submit frees a submit slot.
        assert!(matches!(
            inbox.next_message(),
            NextMessage::Message(Message::Submit { .. })
        ));
        let p4 = writer.try_reserve_permit().unwrap();
        let (tx4, _rx4) = reply_channel();
        assert!(inbox
            .try_send_submit(Uuid::new_v4(), vec![4], p4, tx4)
            .is_ok());

        // Control messages succeed in Running and Draining.
        assert!(inbox.accepts_control());
        assert!(inbox.send_completed(Uuid::new_v4()).is_ok());

        // Normal backoff sleeps briefly and returns true; Duration::ZERO returns true immediately.
        assert!(inbox.wait_backoff(Duration::ZERO));
        assert!(inbox.wait_backoff(Duration::from_millis(5)));

        // Backoff wakes immediately with false when `stop_submissions` fires.
        let inbox_clone = Arc::clone(&inbox);
        let (woke_tx, woke_rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = woke_tx.send(inbox_clone.wait_backoff(Duration::from_secs(10)));
        });
        thread::sleep(Duration::from_millis(15));
        inbox.stop_submissions();
        assert!(!woke_rx.recv_timeout(Duration::from_millis(500)).unwrap());

        // Draining rejects new submits with Full, still accepts control messages, and reports graceful.
        assert!(inbox.is_graceful_shutdown());
        assert!(inbox.accepts_control());
        assert!(matches!(inbox.submit_rejection(), Some(SubmitError::Full)));
        let p5 = writer.try_reserve_permit().unwrap();
        let (tx5, _rx5) = reply_channel();
        assert!(matches!(
            inbox.try_send_submit(Uuid::new_v4(), vec![5], p5, tx5),
            Err(SubmitError::Full)
        ));
        assert!(inbox.send_completed(Uuid::new_v4()).is_ok());

        // Exited gracefully vs abnormally.
        inbox.mark_appender_exited(true);
        assert!(inbox.is_graceful_shutdown());
        assert!(!inbox.accepts_control());
        assert!(matches!(inbox.submit_rejection(), Some(SubmitError::Full)));
        assert!(inbox.send_completed(Uuid::new_v4()).is_err());

        inbox.mark_appender_exited(false);
        assert!(!inbox.is_graceful_shutdown());
        assert!(!inbox.accepts_control());
        assert!(matches!(
            inbox.submit_rejection(),
            Some(SubmitError::Storage)
        ));

        // Aborted stops backoff immediately and rejects control messages.
        let inbox2 = Inbox::<u32>::new(2);
        inbox2.abort();
        assert!(!inbox2.wait_backoff(Duration::from_secs(5)));
        assert!(!inbox2.is_graceful_shutdown());
        assert!(!inbox2.accepts_control());
        assert!(matches!(inbox2.submit_rejection(), Some(SubmitError::Full)));
        assert!(inbox2.send_completed(Uuid::new_v4()).is_err());
        assert!(matches!(inbox2.next_message(), NextMessage::Aborted));

        // WriterDone stops backoff and triggers NextMessage::Shutdown.
        let inbox3 = Inbox::<u32>::new(2);
        inbox3.mark_writer_done();
        assert!(inbox3.is_writer_done());
        assert!(!inbox3.wait_backoff(Duration::from_secs(5)));
        assert!(matches!(inbox3.submit_rejection(), Some(SubmitError::Full)));
        assert!(matches!(inbox3.next_message(), NextMessage::Shutdown));

        let _ = handle.shutdown();
    }

    #[test]
    fn appender_submit_enforces_capacity_journal_disk_limit_and_writer_done() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("app-unit.store");
        let (writer, handle) =
            SoleWriter::spawn(Vec::<Vec<u8>>::new(), WriterOptions::new(4)).unwrap();
        let observer: Arc<dyn WriterObserver> = Arc::new(NoopObserver);
        let receipts = Arc::new(MapReceipts::default());
        let commands = Arc::new(DummyCommands);
        let executor = Arc::new(NoopExecutor);

        // 1. `pending.len() >= capacity` while journal has plenty of room -> SubmitError::Full.
        let (journal, _) = Journal::open(&base, "cap_check").unwrap();
        let inbox = Inbox::<Vec<Vec<u8>>>::new(4);
        let existing_entry = Entry {
            id: Uuid::new_v4(),
            sequence: 1,
            written_at_micros: 0,
            payload: vec![1, 2, 3],
        };
        let mut appender = Appender {
            journal,
            pending: vec![existing_entry],
            inbox: Arc::clone(&inbox),
            receipts: Arc::clone(&receipts),
            observer: Arc::clone(&observer),
            capacity: 1,
            index: Arc::new(Mutex::new(HashMap::new())),
            commands: Arc::clone(&commands),
            executor: Arc::clone(&executor),
        };
        let permit = writer.try_reserve_permit().unwrap();
        let (tx, rx) = reply_channel();
        appender
            .submit(Uuid::new_v4(), vec![9], permit, tx)
            .unwrap();
        assert!(matches!(rx.recv().unwrap(), Err(SubmitError::Full)));

        // 2. `!journal.has_room(payload.len())` while `pending.len() < capacity` -> SubmitError::Full.
        let base2 = tmp.path().join("disk-limit.store");
        let (mut journal2, _) = Journal::open(&base2, "disk_check").unwrap();
        let big_entries: Vec<Entry> = (1u64..=1010)
            .map(|seq| Entry {
                id: Uuid::from_u128(u128::from(seq)),
                sequence: seq,
                written_at_micros: 0,
                payload: vec![b'a'; MAX_PAYLOAD],
            })
            .collect();
        journal2.compact_sync(&big_entries).unwrap();
        assert!(!journal2.has_room(MAX_PAYLOAD).unwrap());
        let mut appender2 = Appender {
            journal: journal2,
            pending: Vec::new(),
            inbox: Arc::clone(&inbox),
            receipts: Arc::clone(&receipts),
            observer: Arc::clone(&observer),
            capacity: 2000,
            index: Arc::new(Mutex::new(HashMap::new())),
            commands: Arc::clone(&commands),
            executor: Arc::clone(&executor),
        };
        let permit2 = writer.try_reserve_permit().unwrap();
        let (tx2, rx2) = reply_channel();
        appender2
            .submit(Uuid::new_v4(), vec![b'b'; MAX_PAYLOAD], permit2, tx2)
            .unwrap();
        assert!(matches!(rx2.recv().unwrap(), Err(SubmitError::Full)));

        // 3. `is_writer_done()` inside `Appender::submit` returns SubmitError::Storage without appending.
        inbox.mark_writer_done();
        let permit3 = writer.try_reserve_permit().unwrap();
        let (tx3, rx3) = reply_channel();
        appender2
            .submit(Uuid::new_v4(), vec![1], permit3, tx3)
            .unwrap();
        assert!(matches!(rx3.recv().unwrap(), Err(SubmitError::Storage)));

        let _ = handle.shutdown();
    }

    #[test]
    fn journaled_command_fails_closed_when_appender_dead_but_succeeds_on_graceful_shutdown() {
        let commands = Arc::new(DummyCommands);
        let executor = Arc::new(NoopExecutor);

        // Case A: appender exited abnormally -> JournaledCommand returns fatal error!
        let inbox_dead = Inbox::<Vec<Vec<u8>>>::new(2);
        inbox_dead.mark_appender_exited(false);
        let (writer, handle) =
            SoleWriter::spawn(Vec::<Vec<u8>>::new(), WriterOptions::new(4)).unwrap();
        let cmd = JournaledCommand {
            entry: Entry {
                id: Uuid::new_v4(),
                sequence: 1,
                written_at_micros: 0,
                payload: vec![1],
            },
            commands: Arc::clone(&commands),
            executor: Arc::clone(&executor),
            inbox: Arc::clone(&inbox_dead),
        };
        let _ = writer.send_task_async(move |_tx: ReplySender<()>| cmd);
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(handle.shutdown());
        });
        match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
            Err(ShutdownError::Fatal(err)) => {
                assert!(err.to_string().contains("append owner stopped"))
            }
            other => panic!("expected Fatal error when appender died abnormally, got {other:?}"),
        }

        // Case B: appender exited gracefully -> JournaledCommand succeeds cleanly!
        let inbox_graceful = Inbox::<Vec<Vec<u8>>>::new(2);
        inbox_graceful.mark_appender_exited(true);
        let (writer2, handle2) =
            SoleWriter::spawn(Vec::<Vec<u8>>::new(), WriterOptions::new(4)).unwrap();
        let cmd2 = JournaledCommand {
            entry: Entry {
                id: Uuid::new_v4(),
                sequence: 1,
                written_at_micros: 0,
                payload: vec![2],
            },
            commands,
            executor,
            inbox: Arc::clone(&inbox_graceful),
        };
        let _ = writer2.send_task_async(move |_tx: ReplySender<()>| cmd2);
        let (tx2, rx2) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx2.send(handle2.shutdown());
        });
        let items = rx2.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        assert_eq!(items, vec![vec![2]]);
    }

    #[test]
    fn fast_bounded_submit_and_shutdown_catch_appender_run_and_writer_done_mutants() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("fast-bound.store");
        let receipts = Arc::new(MapReceipts::default());
        let (_writer, producer, handle) = open_simple(
            &base,
            Vec::<Vec<u8>>::new(),
            WriterOptions::new(4),
            receipts,
            Arc::new(DummyCommands),
            Arc::new(NoopExecutor),
        )
        .unwrap();

        // Bound `producer.submit` so `Appender::run -> Ok(())` fails in <500ms instead of hanging.
        let p = producer.clone();
        let (sub_tx, sub_rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = sub_tx.send(p.submit(Uuid::new_v4(), vec![42]));
        });
        let rcpt = sub_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("producer.submit timed out")
            .unwrap();
        assert_eq!(rcpt.state, State::Queued);

        // Bound `handle.shutdown` so `mark_writer_done`/`WriterDoneGuard::drop` fail in <500ms.
        let (sd_tx, sd_rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = sd_tx.send(handle.shutdown());
        });
        let items = sd_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("DurableHandle::shutdown timed out")
            .unwrap();
        assert_eq!(items, vec![vec![42]]);
    }

    #[test]
    fn durable_handle_is_finished_requires_both_writer_and_appender() {
        let (_writer, writer_handle) = SoleWriter::spawn(0u32, WriterOptions::new(2)).unwrap();
        // Drop `_writer` so `writer_handle` finishes on its own while the appender thread is blocked.
        drop(_writer);
        let deadline = Instant::now() + Duration::from_secs(1);
        while !writer_handle.is_finished() {
            assert!(Instant::now() < deadline, "writer thread did not finish");
            thread::sleep(Duration::from_millis(2));
        }

        let (release_tx, release_rx) = mpsc::channel::<()>();
        let appender = thread::spawn(move || {
            let _ = release_rx.recv();
            Ok(())
        });
        let inbox = Inbox::<u32>::new(2);
        let handle = DurableHandle {
            inbox: inbox as Arc<dyn InboxControl>,
            writer: Some(writer_handle),
            appender: Some(appender),
        };

        // Writer is finished, appender is NOT finished -> `is_finished()` MUST be false.
        assert!(!handle.is_finished());

        release_tx.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while !handle.is_finished() {
            assert!(Instant::now() < deadline, "appender thread did not finish");
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(handle.shutdown().unwrap(), 0);
    }
}
