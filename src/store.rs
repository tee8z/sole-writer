//! The admission side of the sole writer: every write as a typed command, and
//! the bounded queue commands wait in. Domains own their command enums and
//! dispatch; this module only carries each one to the writer.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use futures::future::BoxFuture;
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

#[cfg(feature = "durable")]
use crate::durable::Producer;
use crate::{
    writer::{WriterClock, WriterContext},
    WriteError, WriteOutcome, WriterObserver,
};

/// Keeps the observer's active-write count honest even when a queued future is cancelled or
/// dropped before reaching the writer.
pub(crate) struct ActiveGuard(Arc<dyn WriterObserver>);

impl ActiveGuard {
    pub(crate) fn new(observer: &Arc<dyn WriterObserver>) -> Self {
        observer.on_admitted();
        Self(observer.clone())
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.on_active_done();
    }
}

/// What applying one write command returns. The queue carries `dyn WriteMessage`, so the
/// application has to name a boxed future: that is the type erasure this boundary requires.
pub type Applied<'a> = BoxFuture<'a, anyhow::Result<()>>;

/// One write, owned by one domain. Each domain implements it on its own typed
/// `writes::Mutation` enum, so the queue carries a boxed command and this kernel names
/// no domain.
pub trait WriteMessage: Send + 'static {
    /// Apply this command, which means running its own dispatch and handing each arm's
    /// work to [`crate::transact`]. `Err` only when the connection itself is unusable; a
    /// failed write rolls back, replies, and leaves the writer running.
    fn apply<'a>(self: Box<Self>, cx: &'a mut WriterContext<'_>) -> Applied<'a>;

    /// Test seam: the journaled operation this command completes, so the durable queue's
    /// tests can tell one admitted command from another. Only a journal entry answers.
    #[cfg(all(test, feature = "durable"))]
    fn durable_operation(&self) -> Option<uuid::Uuid> {
        None
    }
}

/// MessageCodec only tests send: they hold the writer, inject failures, or run raw statements.
#[cfg(any(test, feature = "test-support"))]
pub(crate) enum TestMutation {
    /// Holds the writer until released, so ordering tests can queue work behind it.
    Hold {
        started: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    },
    /// Lets `skip` transactions commit, then makes the next [`crate::transact`]
    /// roll back after its apply and reply with an injected error, so tests
    /// reach failure paths without triggers.
    FailCommit {
        skip: usize,
        respond_to: oneshot::Sender<Result<(), WriteError>>,
    },
    /// Runs statements in order in one writer transaction, for the writer's own
    /// lifecycle tests. With `hold`, it signals once they ran and keeps the
    /// transaction open until released.
    Execute {
        statements: Vec<&'static str>,
        hold: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
        respond_to: oneshot::Sender<Result<u64, WriteError>>,
    },
}

/// The write queue's free places, held by a test.
#[cfg(any(test, feature = "test-support"))]
pub struct FullQueue {
    _places: Vec<mpsc::OwnedPermit<Admitted>>,
}

/// An admitted command, with what the writer needs to account for it.
pub(crate) struct Admitted {
    pub(crate) command: Box<dyn WriteMessage>,
    /// Signals when this command leaves the queue and gets the writer's turn.
    pub(crate) started: oneshot::Sender<()>,
    /// Write time is measured from admission, so it includes the queue wait.
    pub(crate) admitted_at: Instant,
    /// Counts the write as queued or executing until the writer records its outcome.
    pub(crate) active: ActiveGuard,
}

/// The admission end of the writer's queue. Domain stores send their typed
/// commands through it and hear whether each one worked.
///
/// Its write-fault seams are callers' fault-injection vocabulary, so they carry the
/// `test-support` predicate rather than `cfg(test)`.
#[derive(Clone)]
pub struct MutationSender {
    queue: mpsc::Sender<Admitted>,
    /// Cancelled when shutdown begins, so admission closes at once even while
    /// the writer is still busy with an earlier write.
    closed: CancellationToken,
    observer: Arc<dyn WriterObserver>,
    queue_wait: Duration,
    /// The writer's clock, which tests pin.
    clock: WriterClock,
    #[cfg(feature = "durable")]
    durable: Option<Producer>,
}

impl MutationSender {
    pub(crate) fn new(
        queue: mpsc::Sender<Admitted>,
        closed: CancellationToken,
        observer: Arc<dyn WriterObserver>,
        queue_wait: Duration,
        #[cfg(feature = "durable")] durable: Option<Producer>,
    ) -> Self {
        Self {
            queue,
            closed,
            observer,
            queue_wait,
            clock: WriterClock::default(),
            #[cfg(feature = "durable")]
            durable,
        }
    }

    pub(crate) fn with_clock(self, clock: WriterClock) -> Self {
        Self { clock, ..self }
    }

    /// The writer's time now: the system clock, which a test build can pin. A check outside the
    /// writer that must agree with the writer's commands, such as the step of a sign-in code,
    /// reads it here.
    pub fn now(&self) -> OffsetDateTime {
        self.clock.now()
    }

    /// Whether write admission has closed because shutdown began or the writer task exited.
    ///
    /// Callers retrying [`WriteError::Unavailable`] can check this to distinguish transient
    /// queue-full backpressure (`false`) from a stopped writer (`true`).
    pub fn is_closed(&self) -> bool {
        self.closed.is_cancelled() || self.queue.is_closed()
    }

    /// The durable queue producer when the database was opened with [`crate::Database::open_durable`].
    #[cfg(feature = "durable")]
    pub fn try_durable(&self) -> Option<&Producer> {
        self.durable.as_ref()
    }

    /// The durable queue producer; panics if the database was opened without a durable queue.
    #[cfg(feature = "durable")]
    pub fn durable(&self) -> &Producer {
        self.durable
            .as_ref()
            .expect("database was opened without a durable command queue")
    }

    #[cfg(all(test, feature = "durable"))]
    pub(crate) fn queue_for_test(&self) -> &mpsc::Sender<Admitted> {
        &self.queue
    }

    /// Take every free place in the write queue until the answer drops, so the writer refuses
    /// new writes before admission, as a queue full of other work does.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn fill_queue(&self) -> FullQueue {
        let mut places = Vec::new();
        for _ in 0..self.queue.capacity() {
            let place = self.queue.clone().reserve_owned().await;
            places.push(place.expect("the writer is running"));
        }
        FullQueue { _places: places }
    }

    /// The clock the writer reads at each command's turn.
    #[cfg(any(test, feature = "test-support"))]
    pub fn clock(&self) -> &WriterClock {
        &self.clock
    }

    /// Rejected admission (queue full or writer closed) means nothing ran. Once
    /// admitted, callers wait at most `queue_wait` for the writer's turn. A lost
    /// reply or timed-out queue wait is `outcome_unknown`; the write still runs to completion.
    pub async fn send<Output, CommandError, MutationError, Command>(
        &self,
        mutation: impl FnOnce(oneshot::Sender<Result<Output, CommandError>>) -> Command,
        outcome_unknown: CommandError,
    ) -> Result<Output, MutationError>
    where
        Command: WriteMessage,
        MutationError: From<WriteError> + From<CommandError>,
    {
        let (respond_to, response) = oneshot::channel();
        // The one place a domain's typed command becomes the queue's `dyn WriteMessage`.
        let started = self.admit(Box::new(mutation(respond_to)))?;
        match tokio::time::timeout(self.queue_wait, started).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) | Err(_) => return Err(MutationError::from(outcome_unknown)),
        }
        response
            .await
            .map_err(|_| MutationError::from(outcome_unknown))?
            .map_err(MutationError::from)
    }

    /// Admit a transactional write closure directly to the sole writer.
    ///
    /// With the default `macros` feature enabled, prefer `#[sole_writer::write(conn, now)]`
    /// on your async methods, or implement [`WriteMessage`] on a typed domain `Mutation` enum
    /// for large multi-module domains.
    pub async fn write<T, E, F>(&self, apply: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<WriteError> + Send + 'static,
        F: for<'c> FnOnce(
                &'c mut sqlx::SqliteConnection,
                OffsetDateTime,
            ) -> BoxFuture<'c, Result<T, E>>
            + Send
            + 'static,
    {
        enum ClosureError<E> {
            Domain(E),
            Write(WriteError),
        }

        impl<E> From<sqlx::Error> for ClosureError<E> {
            fn from(error: sqlx::Error) -> Self {
                Self::Write(WriteError::Database(error))
            }
        }

        impl<E> From<WriteError> for ClosureError<E> {
            fn from(error: WriteError) -> Self {
                Self::Write(error)
            }
        }

        struct ClosureCommand<F, T, E> {
            apply: F,
            respond_to: oneshot::Sender<Result<T, ClosureError<E>>>,
        }

        impl<F, T, E> WriteMessage for ClosureCommand<F, T, E>
        where
            T: Send + 'static,
            E: From<WriteError> + Send + 'static,
            F: for<'c> FnOnce(
                    &'c mut sqlx::SqliteConnection,
                    OffsetDateTime,
                ) -> BoxFuture<'c, Result<T, E>>
                + Send
                + 'static,
        {
            fn apply<'a>(self: Box<Self>, cx: &'a mut WriterContext<'_>) -> Applied<'a> {
                Box::pin(async move {
                    let Self { apply, respond_to } = *self;
                    let now = cx.now();
                    crate::transact(cx, respond_to, async move |conn| {
                        apply(conn, now).await.map_err(ClosureError::Domain)
                    })
                    .await
                })
            }
        }

        self.send(
            |respond_to| ClosureCommand { apply, respond_to },
            ClosureError::Write(WriteError::OutcomeUnknown),
        )
        .await
        .map_err(|err| match err {
            ClosureError::Domain(domain) => domain,
            ClosureError::Write(write) => E::from(write),
        })
    }

    /// Run `PRAGMA wal_checkpoint(...)` on the sole writer's connection outside any transaction.
    ///
    /// Because write commands execute inside `BEGIN IMMEDIATE` transactions, `PRAGMA wal_checkpoint`
    /// cannot run inside [`Self::write`]. This serializes the checkpoint on the writer queue between
    /// transactions without emitting transaction outcome or duration telemetry to [`WriterObserver`].
    pub async fn checkpoint(
        &self,
        mode: crate::CheckpointMode,
    ) -> Result<crate::WalCheckpoint, WriteError> {
        struct CheckpointCommand {
            mode: crate::CheckpointMode,
            respond_to: oneshot::Sender<Result<crate::WalCheckpoint, WriteError>>,
        }

        impl WriteMessage for CheckpointCommand {
            fn apply<'a>(self: Box<Self>, cx: &'a mut WriterContext<'_>) -> Applied<'a> {
                Box::pin(async move {
                    let Self { mode, respond_to } = *self;
                    let result = cx.checkpoint(mode).await.map_err(WriteError::Database);
                    cx.drop_active();
                    let _ = respond_to.send(result);
                    Ok(())
                })
            }
        }

        self.send(
            |respond_to| CheckpointCommand { mode, respond_to },
            WriteError::OutcomeUnknown,
        )
        .await
    }

    /// Queue a command without waiting for capacity: a full or closed queue
    /// rejects it immediately.
    pub(crate) fn admit(
        &self,
        command: Box<dyn WriteMessage>,
    ) -> Result<oneshot::Receiver<()>, WriteError> {
        if self.closed.is_cancelled() {
            self.observer.on_outcome(WriteOutcome::Rejected);
            return Err(WriteError::Unavailable);
        }
        let (started, turn) = oneshot::channel();
        let admitted = Admitted {
            command,
            started,
            admitted_at: Instant::now(),
            active: ActiveGuard::new(&self.observer),
        };
        self.queue.try_send(admitted).map_err(|_| {
            self.observer.on_outcome(WriteOutcome::Rejected);
            WriteError::Unavailable
        })?;
        Ok(turn)
    }

    /// Occupy the writer until `release` is sent or dropped. `started` fires
    /// once the writer reaches the hold.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (started, reached) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let _turn = self
            .admit(Box::new(TestMutation::Hold {
                started,
                release: released,
            }))
            .expect("the writer admits a hold");
        (reached, release)
    }

    /// Arm the injected failure for the writer transaction after the next
    /// `skip`. Returns once the writer has armed it, so every write admitted
    /// afterwards counts.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn fail_commit_after(&self, skip: usize) {
        self.send::<_, _, WriteError, _>(
            |respond_to| TestMutation::FailCommit { skip, respond_to },
            WriteError::OutcomeUnknown,
        )
        .await
        .expect("the writer arms the injected failure");
    }

    /// Run `statements` in order in one writer transaction. With `hold`, signal
    /// once they ran and keep the transaction open until released.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn execute(
        &self,
        statements: Vec<&'static str>,
        hold: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    ) -> Result<u64, WriteError> {
        self.send(
            |respond_to| TestMutation::Execute {
                statements,
                hold,
                respond_to,
            },
            WriteError::OutcomeUnknown,
        )
        .await
    }
}
