//! The sole writer. One task owns the writable connection and the receiving
//! end of the queue, and applies admitted commands one at a time, in
//! admission order.
//!
//! The task starts in [`crate::Database::open`], so admitted writes run even
//! before [`Writer::run`] is first polled; `Writer` owns its lifecycle. On
//! shutdown, admission closes, every admitted write drains, then the readers
//! and the writable connection close. An abandoned `Writer` stops the task:
//! its running write rolls back and queued writes report an unknown outcome.

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

use anyhow::{anyhow, Context, Result};
use sqlx::{Connection, SqliteConnection, SqlitePool};
use time::OffsetDateTime;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

#[cfg(feature = "durable")]
use crate::durable;
#[cfg(any(test, feature = "test-support"))]
use crate::store::{Applied, TestMutation, WriteCommand};
use crate::{
    store::{ActiveGuard, Admitted},
    WriteOutcome, WriterObserver,
};

/// Owns the writer task's lifecycle. Exactly one of these exists.
pub struct Writer {
    task: JoinHandle<Result<()>>,
    #[cfg(feature = "durable")]
    appender: Option<JoinHandle<Result<()>>>,
    /// Asks the task to drain every admitted write and close the database.
    drain: CancellationToken,
    /// Closes admission for every `MutationSender`.
    admission: CancellationToken,
    ready: Arc<AtomicBool>,
}

/// The writer task's state.
struct Task {
    connection: SqliteConnection,
    readers: SqlitePool,
    /// The readiness probe's own read connection, closed with the readers.
    health: SqlitePool,
    mutations: mpsc::Receiver<Admitted>,
    observer: Arc<dyn WriterObserver>,
    ready: Arc<AtomicBool>,
    clock: WriterClock,
    #[cfg(feature = "durable")]
    durable: Option<mpsc::Sender<durable::Message>>,
    #[cfg(feature = "durable")]
    admission: CancellationToken,
    #[cfg(feature = "durable")]
    recovery: Vec<Admitted>,
    /// Armed by `TestMutation::FailCommit`: how many more transactions commit before
    /// one fails.
    #[cfg(any(test, feature = "test-support"))]
    fail_commit: Option<usize>,
}

#[cfg(feature = "durable")]
pub(crate) struct DurableInbox {
    pub producer: durable::Producer,
    pub appender: durable::Appender,
    pub recovery: Vec<Admitted>,
}

pub(crate) struct Inbox {
    pub receiver: mpsc::Receiver<Admitted>,
    #[cfg(feature = "durable")]
    pub durable: Option<DurableInbox>,
}

/// One admitted command's view of the writer: the writable connection, the
/// clock, and the record that [`transact`] completes before it replies. The
/// durable queue's own handles stay private to the database kernel.
pub struct WriterContext<'c> {
    connection: &'c mut SqliteConnection,
    clock: &'c WriterClock,
    record: WriteRecord<'c>,
    /// The durable queue's append owner, which a journaled command tells once its
    /// receipt has committed.
    #[cfg(feature = "durable")]
    appender: Option<&'c mpsc::Sender<durable::Message>>,
    /// Closed when shutdown begins, which is when a stopped append owner is expected.
    #[cfg(feature = "durable")]
    admission: &'c CancellationToken,
    #[cfg(any(test, feature = "test-support"))]
    fail_commit: &'c mut Option<usize>,
}

impl WriterContext<'_> {
    /// The time of this command's turn. A queued command decides with the
    /// time it runs, not the time it was sent.
    pub fn now(&self) -> OffsetDateTime {
        self.clock.now()
    }

    /// Run `PRAGMA wal_checkpoint(...)` directly on the writer's connection outside any transaction.
    pub(crate) async fn checkpoint(
        &mut self,
        mode: crate::CheckpointMode,
    ) -> Result<crate::WalCheckpoint, sqlx::Error> {
        let (busy, log_frames, checkpointed_frames): (i64, i64, i64) =
            sqlx::query_as(mode.pragma_sql())
                .fetch_one(&mut *self.connection)
                .await?;
        Ok(crate::WalCheckpoint {
            busy,
            log_frames,
            checkpointed_frames,
        })
    }

    /// Release the active-command guard before replying so the observer sees queue depth drop
    /// before the caller observes the reply, without emitting transaction outcome/duration metrics.
    pub(crate) fn drop_active(&mut self) {
        self.record.active.take();
    }

    /// The durable queue's append owner. Only a journaled command uses it.
    #[cfg(feature = "durable")]
    pub(crate) fn appender(&self) -> &mpsc::Sender<durable::Message> {
        self.appender
            .expect("journaled command ran without a durable append owner")
    }

    /// Whether admission has already closed, so a stopped append owner is shutdown
    /// rather than a fault.
    #[cfg(feature = "durable")]
    pub(crate) fn admission_closed(&self) -> bool {
        self.admission.is_cancelled()
    }
}

/// The writer's clock: the system clock, which a test build can pin.
#[derive(Clone, Default)]
pub struct WriterClock {
    #[cfg(any(test, feature = "test-support"))]
    pinned: Arc<std::sync::Mutex<Option<OffsetDateTime>>>,
}

impl WriterClock {
    pub(crate) fn now(&self) -> OffsetDateTime {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(pinned) = *self.pinned.lock().expect("writer clock") {
            return pinned;
        }
        OffsetDateTime::now_utc()
    }

    /// Pin the time later turns read, or `None` for the system clock again.
    /// Returns the previous pin.
    #[cfg(any(test, feature = "test-support"))]
    pub fn pin(&self, at: Option<OffsetDateTime>) -> Option<OffsetDateTime> {
        std::mem::replace(&mut *self.pinned.lock().expect("writer clock"), at)
    }
}

/// How one admitted write is accounted for in the write observer.
struct WriteRecord<'c> {
    observer: &'c dyn WriterObserver,
    admitted_at: Instant,
    active: Option<ActiveGuard>,
}

/// The read pools the writer closes after its last write: the shared readers and the
/// readiness probe's own connection.
pub(crate) struct ReadPools {
    pub readers: SqlitePool,
    pub health: SqlitePool,
}

impl Writer {
    #[cfg(any(test, feature = "test-support"))]
    pub async fn abort_for_test(mut self) {
        self.task.abort();
        #[cfg(feature = "durable")]
        if let Some(appender) = self.appender.as_mut() {
            appender.abort();
        }
        let _ = (&mut self.task).await;
        #[cfg(feature = "durable")]
        if let Some(appender) = self.appender.as_mut() {
            let _ = appender.await;
        }
    }

    pub(crate) fn start(
        connection: SqliteConnection,
        ReadPools { readers, health }: ReadPools,
        inbox: Inbox,
        observer: Arc<dyn WriterObserver>,
        admission: CancellationToken,
        ready: Arc<AtomicBool>,
        clock: WriterClock,
    ) -> Self {
        let drain = CancellationToken::new();
        #[cfg(feature = "durable")]
        let (durable_inbox, appender_handle, recovery) = match inbox.durable {
            Some(DurableInbox {
                producer,
                appender,
                recovery,
            }) => (
                Some(producer.inbox.clone()),
                Some(tokio::spawn(appender.run(drain.clone()))),
                recovery,
            ),
            None => (None, None, Vec::new()),
        };
        let task = Task {
            connection,
            readers,
            health,
            mutations: inbox.receiver,
            observer,
            ready: ready.clone(),
            clock,
            #[cfg(feature = "durable")]
            durable: durable_inbox,
            #[cfg(feature = "durable")]
            admission: admission.clone(),
            #[cfg(feature = "durable")]
            recovery,
            #[cfg(any(test, feature = "test-support"))]
            fail_commit: None,
        };
        Self {
            task: tokio::spawn(task.run(drain.clone())),
            #[cfg(feature = "durable")]
            appender: appender_handle,
            drain,
            admission,
            ready,
        }
    }

    /// Waits for the shutdown signal, stops admissions, drains every
    /// accepted write, then closes readers before the writable connection.
    /// Litestream attempts its final sync after this child process exits
    /// successfully, so the close order matters. Returns early if the writer
    /// stops on its own because its connection became unusable.
    pub async fn run(mut self, shutdown: CancellationToken) -> Result<()> {
        #[cfg(feature = "durable")]
        if let Some(mut appender) = self.appender.take() {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => {}
                stopped = &mut self.task => return stopped.context("database writer task")?,
                stopped = &mut appender => {
                    stopped.context("durable append task")??;
                    return Err(anyhow!("durable append task stopped unexpectedly"));
                }
            }
            self.ready.store(false, Ordering::Release);
            self.admission.cancel();
            self.drain.cancel();
            let (writer, appender) = tokio::join!(&mut self.task, &mut appender);
            writer.context("database writer task")??;
            return appender.context("durable append task")?;
        }

        tokio::select! {
            biased;
            () = shutdown.cancelled() => {}
            stopped = &mut self.task => return stopped.context("database writer task")?,
        }
        self.ready.store(false, Ordering::Release);
        self.admission.cancel();
        self.drain.cancel();
        (&mut self.task).await.context("database writer task")?
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // Normal shutdown has already drained the task; an abandoned owner
        // stops it, rolling back the running write.
        self.ready.store(false, Ordering::Release);
        self.admission.cancel();
        self.task.abort();
        #[cfg(feature = "durable")]
        if let Some(appender) = &self.appender {
            appender.abort();
        }
    }
}

impl Task {
    async fn run(mut self, drain: CancellationToken) -> Result<()> {
        let result = self.process(drain).await;
        self.ready.store(false, Ordering::Release);
        result?;
        self.readers.close().await;
        self.health.close().await;
        self.connection.close().await?;
        Ok(())
    }

    async fn process(&mut self, drain: CancellationToken) -> Result<()> {
        #[cfg(feature = "durable")]
        for admitted in std::mem::take(&mut self.recovery) {
            self.execute(admitted).await?;
        }
        loop {
            tokio::select! {
                biased;
                () = drain.cancelled() => break,
                next = self.mutations.recv() => match next {
                    Some(admitted) => self.execute(admitted).await?,
                    // Every `Database` handle is gone: nothing more can be admitted.
                    None => break,
                },
            }
        }
        // Admission closes: a later send fails as unavailable. Then every
        // write admitted before this point runs.
        self.mutations.close();
        while let Some(admitted) = self.mutations.recv().await {
            self.execute(admitted).await?;
        }
        Ok(())
    }

    /// Err only when the connection itself is unusable; a failed write
    /// rolls back, replies, and leaves the writer running.
    async fn execute(&mut self, admitted: Admitted) -> Result<()> {
        let Admitted {
            command,
            started,
            admitted_at,
            active,
        } = admitted;
        let _ = started.send(());
        let mut cx = WriterContext {
            connection: &mut self.connection,
            clock: &self.clock,
            record: WriteRecord {
                observer: self.observer.as_ref(),
                admitted_at,
                active: Some(active),
            },
            #[cfg(feature = "durable")]
            appender: self.durable.as_ref(),
            #[cfg(feature = "durable")]
            admission: &self.admission,
            #[cfg(any(test, feature = "test-support"))]
            fail_commit: &mut self.fail_commit,
        };
        // The command owns its dispatch: this kernel names no domain.
        command.apply(&mut cx).await
    }
}

#[cfg(any(test, feature = "test-support"))]
impl WriteCommand for TestMutation {
    fn apply<'a>(self: Box<Self>, cx: &'a mut WriterContext<'_>) -> Applied<'a> {
        Box::pin(self.run(cx))
    }
}

#[cfg(any(test, feature = "test-support"))]
impl TestMutation {
    async fn run(self, cx: &mut WriterContext<'_>) -> Result<()> {
        match self {
            Self::Hold { started, release } => {
                let _ = started.send(());
                let _ = release.await;
                Ok(())
            }
            Self::FailCommit { skip, respond_to } => {
                *cx.fail_commit = Some(skip);
                let _ = respond_to.send(Ok(()));
                Ok(())
            }
            Self::Execute {
                statements,
                hold,
                respond_to,
            } => {
                transact(cx, respond_to, async |conn| {
                    let mut changed = 0;
                    for statement in statements {
                        changed += sqlx::query(statement)
                            .execute(&mut *conn)
                            .await?
                            .rows_affected();
                    }
                    if let Some((started, release)) = hold {
                        let _ = started.send(());
                        let _ = release.await;
                    }
                    Ok(changed)
                })
                .await
            }
        }
    }
}

/// Run `apply` in one `BEGIN IMMEDIATE` transaction on the writer's connection, then reply.
/// This is the only place that begins, commits or rolls back.
///
/// Using `BEGIN IMMEDIATE` acquires SQLite's write lock up front so read-then-write
/// transactions wait out `lock_wait` when another process (such as Litestream or a blue/green
/// peer) holds a lock, instead of failing immediately with `SQLITE_BUSY_SNAPSHOT` on the first
/// write. It commits on `Ok` and rolls back on `Err`; the outcome is recorded before the caller
/// hears it. Returns `Err` only when begin (for a non-busy fault), commit, or rollback failed,
/// which leaves the connection unusable and stops the writer.
pub async fn transact<T, E>(
    cx: &mut WriterContext<'_>,
    respond_to: oneshot::Sender<Result<T, E>>,
    apply: impl AsyncFnOnce(&mut SqliteConnection) -> Result<T, E>,
) -> Result<()>
where
    E: From<sqlx::Error>,
{
    let mut transaction = match cx.connection.begin_with("BEGIN IMMEDIATE").await {
        Ok(transaction) => transaction,
        Err(error) => {
            let busy = crate::is_sqlite_busy(&error);
            let fault = anyhow!("begin a write transaction: {error}");
            cx.record.finish(WriteOutcome::Failed);
            cx.record.reply(respond_to, Err(E::from(error)), false);
            return if busy { Ok(()) } else { Err(fault) };
        }
    };
    let applied = apply(&mut *transaction).await;
    // The test seam: everything the apply did rolls back, as if a statement
    // inside it had failed last.
    #[cfg(any(test, feature = "test-support"))]
    let applied = match cx.fail_commit.take() {
        Some(0) => applied.and_then(|_| {
            Err(E::from(sqlx::Error::Protocol(
                "injected failure before commit".into(),
            )))
        }),
        Some(skip) => {
            *cx.fail_commit = Some(skip - 1);
            applied
        }
        None => applied,
    };
    match applied {
        Ok(value) => match transaction.commit().await {
            Ok(()) => {
                cx.record.finish(WriteOutcome::Committed);
                cx.record.reply(respond_to, Ok(value), true);
                Ok(())
            }
            // The commit may or may not be durable, so the caller hears an
            // unknown outcome: its reply channel closes unanswered.
            Err(error) => {
                cx.record.finish(WriteOutcome::Failed);
                Err(anyhow!("commit a write transaction: {error}"))
            }
        },
        Err(error) => match transaction.rollback().await {
            Ok(()) => {
                cx.record.finish(WriteOutcome::RolledBack);
                cx.record.reply(respond_to, Err(error), false);
                Ok(())
            }
            Err(rollback) => {
                cx.record.finish(WriteOutcome::Failed);
                cx.record.reply(respond_to, Err(error), false);
                Err(anyhow!("roll back a write transaction: {rollback}"))
            }
        },
    }
}

impl WriteRecord<'_> {
    /// Record how the write ended and stop counting it as active. Runs before
    /// the reply, so a reply is also a barrier for the write observer.
    fn finish(&mut self, outcome: WriteOutcome) {
        self.observer.on_outcome(outcome);
        self.observer.on_duration(self.admitted_at.elapsed());
        self.active.take();
    }

    fn reply<T>(&self, respond_to: oneshot::Sender<T>, result: T, committed: bool) {
        if respond_to.send(result).is_err() {
            self.observer.on_outcome(WriteOutcome::ReplyLost);
            tracing::warn!(committed, "write completed after caller disconnected");
        }
    }
}
