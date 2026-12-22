//! Generic sole-writer thread, [`SoleWriter`] admission handle, [`WriterHandle`] lifecycle owner,
//! [`WriteContext`], and [`QueueTask`] trait.

use std::{
    fmt,
    sync::Arc,
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use crate::{WriteOutcome, WriterObserver};

use super::{
    queue::{ActiveGuard, Admitted, NextItem, Queue, QueueControl, QueuePermit},
    reply::{reply_channel, ReplySender, WriteFuture},
    QueueError, ShutdownError, SpawnError, WriterClock, WriterOptions,
};

#[cfg(any(test, feature = "test-support"))]
use super::{queue::FullQueue, reply::ReplyReceiver};

/// One admitted command's view of the writer thread: the owned resource `T`, the writer's clock,
/// and observer telemetry hooks.
pub struct WriteContext<'a, T> {
    resource: &'a mut T,
    clock: &'a WriterClock,
    observer: &'a dyn WriterObserver,
    admitted_at: Instant,
    active: Option<ActiveGuard>,
}

impl<T> WriteContext<'_, T> {
    /// Mutable access to the writer-owned resource `T`.
    pub fn resource(&mut self) -> &mut T {
        self.resource
    }

    /// The writer's current timestamp for this command's turn.
    pub fn now(&self) -> SystemTime {
        self.clock.now()
    }

    /// Record `outcome`, emit write duration since admission, and drop the active-write guard.
    ///
    /// Call this before sending the command's reply so the reply acts as a barrier for observer
    /// telemetry.
    pub fn finish(&mut self, outcome: WriteOutcome) {
        self.observer.on_outcome(outcome);
        self.observer.on_duration(self.admitted_at.elapsed());
        self.active.take();
    }

    /// Release the active-write guard without recording outcome or duration telemetry.
    ///
    /// Intended for non-transactional maintenance commands (such as SQLite WAL checkpoints) that
    /// still serialize through the writer queue.
    pub fn drop_active(&mut self) {
        self.active.take();
    }

    /// Report that the caller stopped waiting before this command's reply was delivered.
    pub fn report_reply_lost(&self) {
        self.observer.on_outcome(WriteOutcome::ReplyLost);
    }
}

/// A unit of work executed exclusively on the sole writer thread.
///
/// Returning `Err(...)` signals a fatal resource fault: the writer stops immediately without
/// running further queued commands or the shutdown hook, wakes remaining waiters with
/// [`QueueError::OutcomeUnknown`], and surfaces the error via [`ShutdownError::Fatal`].
pub trait QueueTask<T>: Send + 'static {
    fn execute(
        self: Box<Self>,
        cx: &mut WriteContext<'_, T>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>>;
}

/// Cloneable admission handle to a dedicated sole-writer thread owning `T`.
pub struct SoleWriter<T> {
    queue: Arc<Queue<T>>,
    observer: Arc<dyn WriterObserver>,
    queue_wait: Duration,
    clock: WriterClock,
}

impl<T> Clone for SoleWriter<T> {
    fn clone(&self) -> Self {
        self.queue.add_sender();
        Self {
            queue: Arc::clone(&self.queue),
            observer: Arc::clone(&self.observer),
            queue_wait: self.queue_wait,
            clock: self.clock.clone(),
        }
    }
}

impl<T> Drop for SoleWriter<T> {
    fn drop(&mut self) {
        self.queue.remove_sender();
    }
}

impl<T> fmt::Debug for SoleWriter<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SoleWriter")
            .field("closed", &self.is_closed())
            .field("queue_wait", &self.queue_wait)
            .finish_non_exhaustive()
    }
}

impl<T> SoleWriter<T> {
    /// Current time from the writer's clock (pinnable under `test-support`).
    pub fn now(&self) -> SystemTime {
        self.clock.now()
    }

    /// Returns `true` if admission has closed due to shutdown, handle abort/drop, or writer exit.
    ///
    /// Callers receiving [`QueueError::Unavailable`] can inspect this to distinguish transient
    /// full-queue backpressure (`false`) from a closed/stopped writer (`true`).
    pub fn is_closed(&self) -> bool {
        self.queue.is_closed()
    }

    /// Configured maximum time a blocking caller waits for its turn before returning
    /// [`QueueError::OutcomeUnknown`].
    pub fn queue_wait(&self) -> Duration {
        self.queue_wait
    }

    /// The writer's clock, pinnable in tests via [`WriterClock::pin`].
    #[cfg(any(test, feature = "test-support"))]
    pub fn clock(&self) -> &WriterClock {
        &self.clock
    }

    /// Configured bounded queue capacity.
    #[cfg(any(test, feature = "test-support"))]
    #[allow(dead_code)]
    pub(crate) fn queue_capacity(&self) -> usize {
        self.queue.capacity()
    }

    /// Reserve one capacity slot from the shared bounded queue without yet enqueuing a command.
    #[allow(dead_code)]
    pub(crate) fn try_reserve_permit(&self) -> Option<QueuePermit<T>> {
        self.queue.try_reserve_permit()
    }

    /// Close admission on the shared queue (used by durable fail-closed teardown).
    #[allow(dead_code)]
    pub(crate) fn close_admission(&self)
    where
        T: Send + 'static,
    {
        QueueControl::close_admission(self.queue.as_ref());
    }
}

impl<T: Send + 'static> SoleWriter<T> {
    /// Spawn a dedicated sole-writer thread owning `resource`.
    ///
    /// Calling [`WriterHandle::shutdown`] drains all admitted commands in FIFO order and returns
    /// the owned `resource`.
    pub fn spawn(
        resource: T,
        options: WriterOptions,
    ) -> Result<(Self, WriterHandle<T>), SpawnError> {
        Self::spawn_with_shutdown(resource, options, Ok)
    }

    /// Spawn a dedicated sole-writer thread owning `resource`, running `on_shutdown(resource)`
    /// after all admitted commands have drained on graceful shutdown.
    pub fn spawn_with_shutdown<F, Out>(
        resource: T,
        options: WriterOptions,
        on_shutdown: F,
    ) -> Result<(Self, WriterHandle<Out>), SpawnError>
    where
        F: FnOnce(T) -> Result<Out, Box<dyn std::error::Error + Send + Sync + 'static>>
            + Send
            + 'static,
        Out: Send + 'static,
    {
        Self::spawn_with_recovery(resource, options, Vec::new(), on_shutdown)
    }

    /// Spawn a dedicated sole-writer thread that executes `recovery` commands in order before
    /// polling newly admitted commands, then runs `on_shutdown(resource)` after graceful drain.
    pub(crate) fn spawn_with_recovery<F, Out>(
        resource: T,
        options: WriterOptions,
        recovery: Vec<Box<dyn QueueTask<T>>>,
        on_shutdown: F,
    ) -> Result<(Self, WriterHandle<Out>), SpawnError>
    where
        F: FnOnce(T) -> Result<Out, Box<dyn std::error::Error + Send + Sync + 'static>>
            + Send
            + 'static,
        Out: Send + 'static,
    {
        if options.capacity == 0 {
            return Err(SpawnError::InvalidCapacity);
        }

        let queue = Queue::new(options.capacity);
        let clock = WriterClock::default();
        let observer = options.observer;
        let queue_wait = options.queue_wait;

        let recovery_admitted: Vec<Admitted<T>> = recovery
            .into_iter()
            .map(|command| Admitted {
                command,
                started: None,
                admitted_at: Instant::now(),
                active: ActiveGuard::new(&observer),
            })
            .collect();

        let thread_queue = Arc::clone(&queue);
        let thread_observer = Arc::clone(&observer);
        let thread_clock = clock.clone();

        let mut builder = thread::Builder::new();
        if let Some(name) = options.thread_name {
            builder = builder.name(name);
        }
        let join = builder.spawn(move || {
            run_writer_thread(
                thread_queue,
                resource,
                thread_observer,
                thread_clock,
                recovery_admitted,
                on_shutdown,
            )
        })?;

        let writer = Self {
            queue: Arc::clone(&queue),
            observer,
            queue_wait,
            clock,
        };
        let handle = WriterHandle {
            queue: queue as Arc<dyn QueueControl>,
            join: Some(join),
        };
        Ok((writer, handle))
    }

    /// Execute `f` exclusively on the writer thread, blocking until its reply arrives.
    ///
    /// Records [`WriteOutcome::Committed`] before replying, and [`WriteOutcome::ReplyLost`] if
    /// the caller timed out waiting for its turn.
    pub fn write<R, F>(&self, f: F) -> Result<R, QueueError>
    where
        R: Send + 'static,
        F: FnOnce(&mut T) -> R + Send + 'static,
    {
        self.write_at(move |resource, _now| f(resource))
    }

    /// Like [`Self::write`], also passing the writer's turn timestamp [`SystemTime`].
    pub fn write_at<R, F>(&self, f: F) -> Result<R, QueueError>
    where
        R: Send + 'static,
        F: FnOnce(&mut T, SystemTime) -> R + Send + 'static,
    {
        self.send_task(|respond_to| WriteClosure {
            apply: f,
            respond_to,
        })
    }

    /// Execute a fallible closure `f` exclusively on the writer thread.
    ///
    /// Records [`WriteOutcome::Committed`] on `Ok` and [`WriteOutcome::RolledBack`] on `Err`.
    /// A returned `Err(E)` does not stop the writer thread.
    pub fn try_write<R, E, F>(&self, f: F) -> Result<R, E>
    where
        R: Send + 'static,
        E: From<QueueError> + Send + 'static,
        F: FnOnce(&mut T) -> Result<R, E> + Send + 'static,
    {
        self.try_write_at(move |resource, _now| f(resource))
    }

    /// Like [`Self::try_write`], also passing the writer's turn timestamp [`SystemTime`].
    pub fn try_write_at<R, E, F>(&self, f: F) -> Result<R, E>
    where
        R: Send + 'static,
        E: From<QueueError> + Send + 'static,
        F: FnOnce(&mut T, SystemTime) -> Result<R, E> + Send + 'static,
    {
        self.send_task(|respond_to| TryWriteClosure {
            apply: f,
            respond_to,
        })
        .map_err(E::from)?
    }

    /// Admit `f` non-blockingly and return a zero-dependency [`WriteFuture`] for its result.
    pub fn write_async<R, F>(&self, f: F) -> Result<WriteFuture<R>, QueueError>
    where
        R: Send + 'static,
        F: FnOnce(&mut T) -> R + Send + 'static,
    {
        self.write_async_at(move |resource, _now| f(resource))
    }

    /// Like [`Self::write_async`], also passing the writer's turn timestamp [`SystemTime`].
    pub fn write_async_at<R, F>(&self, f: F) -> Result<WriteFuture<R>, QueueError>
    where
        R: Send + 'static,
        F: FnOnce(&mut T, SystemTime) -> R + Send + 'static,
    {
        self.send_task_async(|respond_to| WriteClosure {
            apply: f,
            respond_to,
        })
    }

    /// Admit a custom [`QueueTask`] non-blockingly and block for its reply.
    ///
    /// Waits at most [`Self::queue_wait`] for the writer thread to begin executing the command;
    /// once execution begins, waits until the command replies or the writer exits.
    pub fn send_task<R, C>(&self, build: impl FnOnce(ReplySender<R>) -> C) -> Result<R, QueueError>
    where
        R: Send + 'static,
        C: QueueTask<T>,
    {
        let (respond_to, response) = reply_channel();
        let command = Box::new(build(respond_to));
        let started = self
            .queue
            .admit(command, &self.observer, true)?
            .expect("started receiver requested");
        started
            .recv_timeout(self.queue_wait)
            .map_err(|_| QueueError::OutcomeUnknown)?;
        response.recv().map_err(|_| QueueError::OutcomeUnknown)
    }

    /// Admit a custom [`QueueTask`] non-blockingly and return a [`WriteFuture`] for its reply.
    pub fn send_task_async<R, C>(
        &self,
        build: impl FnOnce(ReplySender<R>) -> C,
    ) -> Result<WriteFuture<R>, QueueError>
    where
        R: Send + 'static,
        C: QueueTask<T>,
    {
        let (respond_to, response) = reply_channel();
        let command = Box::new(build(respond_to));
        let _ = self.queue.admit(command, &self.observer, false)?;
        Ok(WriteFuture::new(response))
    }

    /// Reserve all remaining free slots in the bounded queue until the returned [`FullQueue`] is
    /// dropped, forcing subsequent admissions to fail immediately with [`QueueError::Unavailable`].
    #[cfg(any(test, feature = "test-support"))]
    pub fn fill_queue(&self) -> FullQueue {
        self.queue.reserve_remaining()
    }

    /// Admit a barrier command that holds the writer thread until the returned [`ReplySender`] is
    /// sent to or dropped (or [`WriterHandle::abort_for_test`] cancels the hold). The returned
    /// [`ReplyReceiver`] fires once the writer reaches the hold.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold(&self) -> (ReplyReceiver<()>, ReplySender<()>) {
        let (started_tx, started_rx) = reply_channel();
        let (release_tx, release_rx) = reply_channel();
        self.queue.register_hold_cancel(release_rx.hold_cancel());
        let _ = self
            .queue
            .admit(
                Box::new(HoldCommand {
                    started: started_tx,
                    release: release_rx,
                }),
                &self.observer,
                false,
            )
            .expect("the writer admits a hold");
        (started_rx, release_tx)
    }
}

/// Lifecycle owner for a spawned [`SoleWriter`] thread.
///
/// Call [`Self::shutdown`] to close admission, drain every admitted command in FIFO order, run
/// the shutdown hook, and join the thread. Dropping a `WriterHandle` without calling `shutdown`
/// closes and aborts the queue non-blockingly so unstarted queued commands wake immediately with
/// [`QueueError::OutcomeUnknown`].
pub struct WriterHandle<Out = ()> {
    queue: Arc<dyn QueueControl>,
    join: Option<JoinHandle<Result<Out, ShutdownError>>>,
}

impl<Out> WriterHandle<Out> {
    /// Stop admitting new commands immediately without waiting for the writer thread to drain.
    pub fn close_admission(&self) {
        self.queue.close_admission();
    }

    /// Close admission, drain all admitted commands in FIFO order, run the shutdown hook, and
    /// join the writer thread.
    pub fn shutdown(mut self) -> Result<Out, ShutdownError> {
        self.queue.close_admission();
        let join = self.join.take().expect("writer handle already shut down");
        match join.join() {
            Ok(result) => result,
            Err(_) => Err(ShutdownError::Panicked),
        }
    }

    /// Returns `true` if the writer thread has already terminated.
    pub fn is_finished(&self) -> bool {
        self.join.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Abort the queue without draining and join the writer thread so the owned resource is
    /// released before returning.
    #[allow(dead_code)]
    pub(crate) fn abort_and_join(mut self) {
        self.queue.abort();
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }

    /// Close and abort the queue immediately without draining, cancel any active test hold,
    /// clear all unstarted queued commands so waiting callers wake with
    /// [`QueueError::OutcomeUnknown`], and join the writer thread so it is stopped on return.
    #[cfg(any(test, feature = "test-support"))]
    pub fn abort_for_test(self) {
        self.abort_and_join();
    }
}

impl<Out> Drop for WriterHandle<Out> {
    fn drop(&mut self) {
        if self.join.is_some() {
            self.queue.abort();
        }
    }
}

impl<Out> fmt::Debug for WriterHandle<Out> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriterHandle")
            .field("finished", &self.is_finished())
            .finish_non_exhaustive()
    }
}

/// Ensures that any exit from the writer thread (normal return, fatal error, or panic unwind)
/// marks the writer dead/closed and drops all remaining queued commands outside the queue lock.
struct WriterExitGuard<T> {
    queue: Arc<Queue<T>>,
}

impl<T> Drop for WriterExitGuard<T> {
    fn drop(&mut self) {
        self.queue.mark_writer_exited();
    }
}

fn execute_admitted<T: 'static>(
    admitted: Admitted<T>,
    resource: &mut T,
    clock: &WriterClock,
    observer: &dyn WriterObserver,
) -> Result<(), ShutdownError> {
    let Admitted {
        command,
        started,
        admitted_at,
        active,
    } = admitted;
    if let Some(started) = started {
        let _ = started.send(());
    }
    let mut cx = WriteContext {
        resource,
        clock,
        observer,
        admitted_at,
        active: Some(active),
    };
    command.execute(&mut cx).map_err(ShutdownError::Fatal)
}

fn run_writer_thread<T: Send + 'static, F, Out>(
    queue: Arc<Queue<T>>,
    mut resource: T,
    observer: Arc<dyn WriterObserver>,
    clock: WriterClock,
    recovery: Vec<Admitted<T>>,
    on_shutdown: F,
) -> Result<Out, ShutdownError>
where
    F: FnOnce(T) -> Result<Out, Box<dyn std::error::Error + Send + Sync + 'static>>,
{
    let _exit_guard = WriterExitGuard {
        queue: Arc::clone(&queue),
    };

    for admitted in recovery {
        if queue.is_aborted() {
            return Err(ShutdownError::Fatal("writer aborted".into()));
        }
        execute_admitted(admitted, &mut resource, &clock, observer.as_ref())?;
    }

    loop {
        match queue.next_item() {
            NextItem::Item(admitted) => {
                execute_admitted(admitted, &mut resource, &clock, observer.as_ref())?;
            }
            NextItem::DrainComplete => {
                return on_shutdown(resource).map_err(ShutdownError::Fatal);
            }
            NextItem::Aborted => {
                return Err(ShutdownError::Fatal("writer aborted".into()));
            }
        }
    }
}

struct WriteClosure<F, R> {
    apply: F,
    respond_to: ReplySender<R>,
}

impl<T, R, F> QueueTask<T> for WriteClosure<F, R>
where
    R: Send + 'static,
    F: FnOnce(&mut T, SystemTime) -> R + Send + 'static,
{
    fn execute(
        self: Box<Self>,
        cx: &mut WriteContext<'_, T>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
        let Self { apply, respond_to } = *self;
        let now = cx.now();
        let value = apply(cx.resource(), now);
        cx.finish(WriteOutcome::Committed);
        if respond_to.send(value).is_err() {
            cx.report_reply_lost();
        }
        Ok(())
    }
}

pub(super) struct TryWriteClosure<F, R, E> {
    pub(super) apply: F,
    pub(super) respond_to: ReplySender<Result<R, E>>,
}

impl<T, R, E, F> QueueTask<T> for TryWriteClosure<F, R, E>
where
    R: Send + 'static,
    E: Send + 'static,
    F: FnOnce(&mut T, SystemTime) -> Result<R, E> + Send + 'static,
{
    fn execute(
        self: Box<Self>,
        cx: &mut WriteContext<'_, T>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
        let Self { apply, respond_to } = *self;
        let now = cx.now();
        let result = apply(cx.resource(), now);
        let outcome = if result.is_ok() {
            WriteOutcome::Committed
        } else {
            WriteOutcome::RolledBack
        };
        cx.finish(outcome);
        if respond_to.send(result).is_err() {
            cx.report_reply_lost();
        }
        Ok(())
    }
}

#[cfg(any(test, feature = "test-support"))]
struct HoldCommand {
    started: ReplySender<()>,
    release: ReplyReceiver<()>,
}

#[cfg(any(test, feature = "test-support"))]
impl<T> QueueTask<T> for HoldCommand {
    fn execute(
        self: Box<Self>,
        cx: &mut WriteContext<'_, T>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
        let Self { started, release } = *self;
        let _ = started.send(());
        let _ = release.recv();
        cx.drop_active();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fmt,
        sync::{
            atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
            mpsc, Arc,
        },
        thread,
        time::Duration,
    };

    use super::*;
    use crate::WriteOutcome;

    #[derive(Default)]
    struct TestObserver {
        active: AtomicI64,
        committed: AtomicU64,
        failed: AtomicU64,
    }

    impl TestObserver {
        fn active(&self) -> i64 {
            self.active.load(Ordering::Acquire)
        }

        fn committed(&self) -> u64 {
            self.committed.load(Ordering::Acquire)
        }
    }

    impl WriterObserver for TestObserver {
        fn on_admitted(&self) {
            self.active.fetch_add(1, Ordering::AcqRel);
        }

        fn on_active_done(&self) {
            self.active.fetch_sub(1, Ordering::AcqRel);
        }

        fn on_outcome(&self, outcome: WriteOutcome) {
            match outcome {
                WriteOutcome::Committed => {
                    self.committed.fetch_add(1, Ordering::AcqRel);
                }
                WriteOutcome::Failed => {
                    self.failed.fetch_add(1, Ordering::AcqRel);
                }
                _ => {}
            }
        }
    }

    #[derive(Debug)]
    struct TestFatal(&'static str);

    impl fmt::Display for TestFatal {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for TestFatal {}

    struct PushCmd {
        tag: &'static str,
        dropped: Option<Arc<AtomicBool>>,
    }

    impl Drop for PushCmd {
        fn drop(&mut self) {
            if let Some(flag) = &self.dropped {
                flag.store(true, Ordering::Release);
            }
        }
    }

    impl QueueTask<Vec<&'static str>> for PushCmd {
        fn execute(
            self: Box<Self>,
            cx: &mut WriteContext<'_, Vec<&'static str>>,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
            cx.resource().push(self.tag);
            cx.finish(WriteOutcome::Committed);
            Ok(())
        }
    }

    struct BlockingPushCmd {
        tag: &'static str,
        started: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
    }

    impl QueueTask<Vec<&'static str>> for BlockingPushCmd {
        fn execute(
            self: Box<Self>,
            cx: &mut WriteContext<'_, Vec<&'static str>>,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
            let _ = self.started.send(());
            let _ = self.release.recv();
            cx.resource().push(self.tag);
            cx.finish(WriteOutcome::Committed);
            Ok(())
        }
    }

    struct FatalCmd(&'static str);

    impl QueueTask<Vec<&'static str>> for FatalCmd {
        fn execute(
            self: Box<Self>,
            cx: &mut WriteContext<'_, Vec<&'static str>>,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
            cx.finish(WriteOutcome::Failed);
            Err(Box::new(TestFatal(self.0)))
        }
    }

    fn bounded_shutdown<Out: Send + 'static>(
        handle: WriterHandle<Out>,
    ) -> Result<Out, ShutdownError> {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(handle.shutdown());
        });
        rx.recv_timeout(Duration::from_secs(2))
            .expect("shutdown timed out")
    }

    #[test]
    fn queue_permit_shares_capacity_releases_on_drop_and_sends_after_close_admission() {
        let observer = Arc::new(TestObserver::default());
        let observer_dyn: Arc<dyn WriterObserver> =
            Arc::clone(&observer) as Arc<dyn WriterObserver>;
        let (writer, handle) = SoleWriter::spawn(
            Vec::<&'static str>::new(),
            WriterOptions::new(2).observer(Arc::clone(&observer_dyn)),
        )
        .unwrap();
        assert_eq!(writer.queue_capacity(), 2);

        // Hold the writer and queue 1 item (`len == 1`), then reserve 1 permit (`permits == 1`).
        // Together they fill capacity 2, so further writes and permits must reject immediately.
        let (reached, release) = writer.hold();
        reached.recv_timeout(Duration::from_secs(2)).unwrap();
        let (q_done_tx, q_done_rx) = mpsc::channel();
        let queued = writer
            .write_async(move |log| {
                log.push("queued");
                let _ = q_done_tx.send(());
            })
            .unwrap();
        let permit = writer
            .try_reserve_permit()
            .expect("second slot available for permit");
        assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
        assert!(writer.try_reserve_permit().is_none());

        // Dropping the unused permit releases its slot immediately.
        drop(permit);
        let permit = writer
            .try_reserve_permit()
            .expect("slot released after permit drop");
        assert!(writer.try_reserve_permit().is_none());

        // Release hold and wait for `queued` to complete while `permit` is still held; now
        // `len == 0, permits == 1`, leaving 1 free slot for a normal write.
        release.send(()).unwrap();
        drop(queued);
        q_done_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        writer.write(|log| log.push("normal")).unwrap();

        // Closing admission rejects new permits, yet the idle writer MUST wait for the existing
        // `permit` to send or drop before draining.
        handle.close_admission();
        assert!(writer.try_reserve_permit().is_none());
        thread::sleep(Duration::from_millis(20));

        permit.send(
            Box::new(PushCmd {
                tag: "from-permit",
                dropped: None,
            }),
            &observer_dyn,
        );

        let log = bounded_shutdown(handle).unwrap();
        assert_eq!(log, vec!["queued", "normal", "from-permit"]);
        assert_eq!(observer.active(), 0);
        assert_eq!(observer.committed(), 3);
    }

    #[test]
    fn queue_permit_drop_wakes_shutdown_and_send_after_abort_or_fatal_drops_cleanly() {
        let observer = Arc::new(TestObserver::default());
        let observer_dyn: Arc<dyn WriterObserver> =
            Arc::clone(&observer) as Arc<dyn WriterObserver>;

        // 1. Dropping an unused permit while shutdown is waiting wakes shutdown cleanly.
        let (writer, handle) = SoleWriter::spawn(
            Vec::<&'static str>::new(),
            WriterOptions::new(2).observer(Arc::clone(&observer_dyn)),
        )
        .unwrap();
        let permit = writer.try_reserve_permit().unwrap();
        let (sd_tx, sd_rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = sd_tx.send(handle.shutdown());
        });
        thread::sleep(Duration::from_millis(20));
        drop(permit);
        let log = sd_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("dropping permit must wake shutdown")
            .unwrap();
        assert!(log.is_empty());

        // 2. Sending on a permit after abort drops the command cleanly without running it.
        let (writer, handle) = SoleWriter::spawn(
            Vec::<&'static str>::new(),
            WriterOptions::new(2).observer(Arc::clone(&observer_dyn)),
        )
        .unwrap();
        let permit = writer.try_reserve_permit().unwrap();
        handle.abort_for_test();
        let dropped = Arc::new(AtomicBool::new(false));
        permit.send(
            Box::new(PushCmd {
                tag: "never-aborted",
                dropped: Some(Arc::clone(&dropped)),
            }),
            &observer_dyn,
        );
        assert!(dropped.load(Ordering::Acquire));
        assert_eq!(observer.active(), 0);

        // 3. Sending on a permit after writer exited fatally (`!writer_alive`, `aborted == false`)
        //    drops the command cleanly without running it or leaking active count.
        let (writer, handle) = SoleWriter::spawn(
            Vec::<&'static str>::new(),
            WriterOptions::new(2).observer(Arc::clone(&observer_dyn)),
        )
        .unwrap();
        let permit = writer.try_reserve_permit().unwrap();
        let _ = writer.send_task_async(|_tx: ReplySender<()>| FatalCmd("boom"));
        assert!(matches!(
            bounded_shutdown(handle),
            Err(ShutdownError::Fatal(_))
        ));
        let dropped = Arc::new(AtomicBool::new(false));
        permit.send(
            Box::new(PushCmd {
                tag: "never-fatal",
                dropped: Some(Arc::clone(&dropped)),
            }),
            &observer_dyn,
        );
        assert!(dropped.load(Ordering::Acquire));
        assert_eq!(observer.active(), 0);
    }

    #[test]
    fn spawn_with_recovery_runs_before_admitted_writes_and_handles_fatal_and_abort() {
        let observer = Arc::new(TestObserver::default());
        let observer_dyn: Arc<dyn WriterObserver> =
            Arc::clone(&observer) as Arc<dyn WriterObserver>;

        // Zero capacity rejected without leaking active count.
        let err = SoleWriter::spawn_with_recovery(
            Vec::<&'static str>::new(),
            WriterOptions::new(0).observer(Arc::clone(&observer_dyn)),
            vec![Box::new(PushCmd {
                tag: "r0",
                dropped: None,
            })],
            Ok,
        )
        .unwrap_err();
        assert!(matches!(err, SpawnError::InvalidCapacity));
        assert_eq!(observer.active(), 0);

        // Recovery commands run strictly before newly admitted commands.
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (writer, handle) = SoleWriter::spawn_with_recovery(
            Vec::<&'static str>::new(),
            WriterOptions::new(4).observer(Arc::clone(&observer_dyn)),
            vec![
                Box::new(BlockingPushCmd {
                    tag: "recovery-1",
                    started: started_tx,
                    release: release_rx,
                }),
                Box::new(PushCmd {
                    tag: "recovery-2",
                    dropped: None,
                }),
            ],
            Ok,
        )
        .unwrap();
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        // Admit a new command while recovery-1 is still running; it must execute AFTER recovery-2.
        let admitted = writer.write_async(|log| log.push("admitted-1")).unwrap();
        release_tx.send(()).unwrap();
        drop(admitted);
        let log = bounded_shutdown(handle).unwrap();
        assert_eq!(log, vec!["recovery-1", "recovery-2", "admitted-1"]);
        assert_eq!(observer.active(), 0);

        // Fatal error during recovery stops before subsequent recovery commands and surfaces via shutdown.
        let (writer, handle) = SoleWriter::spawn_with_recovery(
            Vec::<&'static str>::new(),
            WriterOptions::new(4).observer(Arc::clone(&observer_dyn)),
            vec![
                Box::new(FatalCmd("recovery failed")),
                Box::new(PushCmd {
                    tag: "recovery-skipped",
                    dropped: None,
                }),
            ],
            Ok,
        )
        .unwrap();
        match bounded_shutdown(handle) {
            Err(ShutdownError::Fatal(err)) => assert_eq!(err.to_string(), "recovery failed"),
            other => panic!("expected ShutdownError::Fatal, got {other:?}"),
        }
        assert!(writer.is_closed());
        assert_eq!(observer.active(), 0);

        // Aborting mid-recovery skips remaining recovery commands cleanly.
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let skipped_ran = Arc::new(AtomicBool::new(false));
        struct FlagCmd(Arc<AtomicBool>);
        impl QueueTask<Vec<&'static str>> for FlagCmd {
            fn execute(
                self: Box<Self>,
                cx: &mut WriteContext<'_, Vec<&'static str>>,
            ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
                self.0.store(true, Ordering::Release);
                cx.finish(WriteOutcome::Committed);
                Ok(())
            }
        }
        let (_writer, handle) = SoleWriter::spawn_with_recovery(
            Vec::<&'static str>::new(),
            WriterOptions::new(4).observer(Arc::clone(&observer_dyn)),
            vec![
                Box::new(BlockingPushCmd {
                    tag: "rec-block",
                    started: started_tx,
                    release: release_rx,
                }),
                Box::new(FlagCmd(Arc::clone(&skipped_ran))),
            ],
            Ok,
        )
        .unwrap();
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let (ab_tx, ab_rx) = mpsc::channel();
        thread::spawn(move || {
            handle.abort_for_test();
            let _ = ab_tx.send(());
        });
        thread::sleep(Duration::from_millis(15));
        release_tx.send(()).unwrap();
        ab_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("abort_for_test timed out");
        assert!(!skipped_ran.load(Ordering::Acquire));
        assert_eq!(observer.active(), 0);
    }
}
