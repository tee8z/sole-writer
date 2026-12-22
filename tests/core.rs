//! Pure-`std` integration tests for `sole_writer::core`.
//!
//! Must compile and pass under `--no-default-features`, `--no-default-features --features test-support`,
//! and `--all-features` without tokio, sqlx, anyhow, or thiserror.

use std::{
    error::Error as _,
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
        mpsc, Arc, Condvar, Mutex,
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant, UNIX_EPOCH},
};

use sole_writer::{
    core::{
        reply_channel, QueueError, QueueTask, RecvError, ReplySender, ShutdownError, SoleWriter,
        SpawnError, WriteContext, WriteFuture, WriterClock, WriterHandle, WriterOptions,
    },
    WriteOutcome, WriterObserver,
};

#[derive(Default)]
struct TestObserver {
    active: AtomicI64,
    max_active: AtomicI64,
    committed: AtomicU64,
    rolled_back: AtomicU64,
    failed: AtomicU64,
    rejected: AtomicU64,
    reply_lost: AtomicU64,
    durations: AtomicU64,
}

impl TestObserver {
    fn active(&self) -> i64 {
        self.active.load(Ordering::Acquire)
    }

    fn durations(&self) -> u64 {
        self.durations.load(Ordering::Acquire)
    }

    fn count(&self, outcome: WriteOutcome) -> u64 {
        match outcome {
            WriteOutcome::Committed => self.committed.load(Ordering::Acquire),
            WriteOutcome::RolledBack => self.rolled_back.load(Ordering::Acquire),
            WriteOutcome::Failed => self.failed.load(Ordering::Acquire),
            WriteOutcome::Rejected => self.rejected.load(Ordering::Acquire),
            WriteOutcome::ReplyLost => self.reply_lost.load(Ordering::Acquire),
        }
    }
}

impl WriterObserver for TestObserver {
    fn on_admitted(&self) {
        let now = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.max_active.fetch_max(now, Ordering::AcqRel);
    }

    fn on_active_done(&self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }

    fn on_outcome(&self, outcome: WriteOutcome) {
        match outcome {
            WriteOutcome::Committed => &self.committed,
            WriteOutcome::RolledBack => &self.rolled_back,
            WriteOutcome::Failed => &self.failed,
            WriteOutcome::Rejected => &self.rejected,
            WriteOutcome::ReplyLost => &self.reply_lost,
        }
        .fetch_add(1, Ordering::AcqRel);
    }

    fn on_duration(&self, _elapsed: Duration) {
        self.durations.fetch_add(1, Ordering::AcqRel);
    }
}

struct ThreadWaker {
    ready: Mutex<bool>,
    cvar: Condvar,
    wakes: AtomicUsize,
}

impl ThreadWaker {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            ready: Mutex::new(false),
            cvar: Condvar::new(),
            wakes: AtomicUsize::new(0),
        })
    }

    fn wait_timeout(&self, deadline: Instant) {
        let mut ready = self.ready.lock().unwrap();
        while !*ready {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .expect("block_on timed out waiting for Future wake");
            let (guard, _) = self.cvar.wait_timeout(ready, remaining).unwrap();
            ready = guard;
        }
        *ready = false;
    }
}

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::AcqRel);
        let mut ready = self.ready.lock().unwrap();
        *ready = true;
        self.cvar.notify_one();
    }
}

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = Box::pin(fut);
    let signal = ThreadWaker::new();
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => signal.wait_timeout(deadline),
        }
    }
}

fn poll_once<F: Future + Unpin>(fut: &mut F) -> (Poll<F::Output>, Arc<ThreadWaker>) {
    let signal = ThreadWaker::new();
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    (Pin::new(fut).poll(&mut cx), signal)
}

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + timeout;
    while !pred() {
        assert!(
            Instant::now() < deadline,
            "timed out after {timeout:?} waiting for {what}"
        );
        thread::sleep(Duration::from_millis(2));
    }
}

fn bounded_shutdown<Out: Send + 'static>(handle: WriterHandle<Out>) -> Result<Out, ShutdownError> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(handle.shutdown());
    });
    rx.recv_timeout(Duration::from_secs(2))
        .expect("WriterHandle::shutdown timed out")
}

#[cfg(feature = "test-support")]
fn bounded_abort<Out: Send + 'static>(handle: WriterHandle<Out>) {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        handle.abort_for_test();
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(2))
        .expect("WriterHandle::abort_for_test timed out");
}

#[derive(Debug, PartialEq, Eq)]
enum DomainErr {
    Queue(QueueError),
    Rejected(&'static str),
}

impl From<QueueError> for DomainErr {
    fn from(err: QueueError) -> Self {
        Self::Queue(err)
    }
}

#[derive(Debug)]
struct FatalErr(&'static str);

impl fmt::Display for FatalErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for FatalErr {}

/// Non-Clone resource to verify `SoleWriter<T>: Clone` does not require `T: Clone`.
struct NonCloneResource {
    log: Vec<u32>,
}

#[test]
fn spawn_rejects_zero_capacity_and_honors_thread_name() {
    let err = SoleWriter::spawn(0u32, WriterOptions::new(0)).unwrap_err();
    assert!(matches!(err, SpawnError::InvalidCapacity));
    assert!(!err.to_string().is_empty());

    let (writer, handle) = SoleWriter::spawn(
        NonCloneResource { log: Vec::new() },
        WriterOptions::new(4)
            .queue_wait(Duration::from_millis(250))
            .thread_name("sole-writer-core-test"),
    )
    .unwrap();
    assert_eq!(writer.queue_wait(), Duration::from_millis(250));
    assert!(!writer.is_closed());

    let cloned = writer.clone();
    let thread_name = cloned
        .write(|res| {
            res.log.push(1);
            thread::current().name().map(str::to_owned)
        })
        .unwrap();
    assert_eq!(thread_name.as_deref(), Some("sole-writer-core-test"));

    let resource = bounded_shutdown(handle).unwrap();
    assert_eq!(resource.log, vec![1]);
}

#[test]
fn dropping_all_senders_finishes_writer_and_returns_resource_on_shutdown() {
    let (writer, handle) = SoleWriter::spawn(0u32, WriterOptions::new(4)).unwrap();
    let writer2 = writer.clone();

    assert_eq!(
        writer.write(|n| {
            *n += 1;
            *n
        }),
        Ok(1)
    );
    // Dropping one clone keeps the writer alive while `writer2` exists.
    drop(writer);
    assert_eq!(
        writer2.write(|n| {
            *n += 2;
            *n
        }),
        Ok(3)
    );
    assert!(!handle.is_finished());

    // Dropping the final sender closes the loop so the writer thread exits automatically.
    drop(writer2);
    wait_until(
        Duration::from_millis(500),
        || handle.is_finished(),
        "writer thread to finish after all SoleWriter handles dropped",
    );
    assert_eq!(bounded_shutdown(handle).unwrap(), 3);
}

#[test]
fn fifo_ordering_and_graceful_shutdown_drain() {
    let observer = Arc::new(TestObserver::default());
    let (writer, handle) = SoleWriter::spawn(
        Vec::<u32>::new(),
        WriterOptions::new(16).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    // Block the writer inside write 0 so writes 1..=8 queue up deterministically in FIFO order.
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let blocker = writer
        .write_async(move |log| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            log.push(0);
            0u32
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let mut futures = Vec::new();
    for i in 1..=8u32 {
        futures.push(
            writer
                .write_async(move |log| {
                    log.push(i);
                    i
                })
                .unwrap(),
        );
    }
    assert_eq!(observer.active(), 9);

    // Begin graceful shutdown while 0 is running and 1..=8 are queued.
    handle.close_admission();
    assert!(writer.is_closed());
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
    assert_eq!(observer.count(WriteOutcome::Rejected), 1);

    let (sd_tx, sd_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = sd_tx.send(handle.shutdown());
    });
    release_tx.send(()).unwrap();

    assert_eq!(block_on(blocker), Ok(0));
    for (idx, fut) in futures.into_iter().enumerate() {
        assert_eq!(block_on(fut), Ok((idx + 1) as u32));
    }

    let final_log = sd_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("shutdown timed out")
        .unwrap();
    assert_eq!(final_log, vec![0, 1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(observer.active(), 0);
    assert_eq!(observer.count(WriteOutcome::Committed), 9);
    assert_eq!(observer.durations(), 9);
}

#[test]
fn full_queue_returns_unavailable_while_open_and_closed_after_shutdown() {
    let observer = Arc::new(TestObserver::default());
    let (writer, handle) = SoleWriter::spawn(
        0u32,
        WriterOptions::new(2).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let first = writer
        .write_async(move |n| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            *n += 1;
            *n
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    // Writer popped `first`; queue now has capacity 2. Fill both slots.
    let q1 = writer
        .write_async(|n| {
            *n += 1;
            *n
        })
        .unwrap();
    let q2 = writer
        .write_async(|n| {
            *n += 1;
            *n
        })
        .unwrap();

    // Third queued write must immediately reject without blocking.
    assert!(!writer.is_closed());
    assert_eq!(writer.write(|n| *n), Err(QueueError::Unavailable));
    assert_eq!(
        writer.write_async(|n| *n).unwrap_err(),
        QueueError::Unavailable
    );
    assert!(!writer.is_closed());
    assert_eq!(observer.count(WriteOutcome::Rejected), 2);

    release_tx.send(()).unwrap();
    assert_eq!(block_on(first), Ok(1));
    assert_eq!(block_on(q1), Ok(2));
    assert_eq!(block_on(q2), Ok(3));

    let total = bounded_shutdown(handle).unwrap();
    assert_eq!(total, 3);
    assert!(writer.is_closed());
    assert_eq!(writer.write(|n| *n), Err(QueueError::Unavailable));
    assert_eq!(observer.count(WriteOutcome::Rejected), 3);
    assert_eq!(observer.active(), 0);
}

#[test]
fn queue_wait_timeout_returns_outcome_unknown_while_write_completes_with_reply_lost() {
    let observer = Arc::new(TestObserver::default());
    let (writer, handle) = SoleWriter::spawn(
        Vec::<&'static str>::new(),
        WriterOptions::new(4)
            .queue_wait(Duration::from_millis(30))
            .observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let blocker = writer
        .write_async(move |log| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            log.push("blocker");
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    // This blocking write gets admitted, then exceeds queue_wait waiting for its turn.
    let timed_out = writer.write(|log| {
        log.push("timed-out-but-ran");
        42u32
    });
    assert_eq!(timed_out, Err(QueueError::OutcomeUnknown));

    // Release blocker and drain via shutdown: the timed-out write MUST still have run!
    release_tx.send(()).unwrap();
    assert_eq!(block_on(blocker), Ok(()));
    let log = bounded_shutdown(handle).unwrap();

    assert_eq!(log, vec!["blocker", "timed-out-but-ran"]);
    assert_eq!(observer.count(WriteOutcome::Committed), 2);
    assert_eq!(observer.count(WriteOutcome::ReplyLost), 1);
    assert_eq!(observer.active(), 0);
}

#[test]
fn zero_queue_wait_times_out_immediately_behind_busy_writer() {
    let (writer, handle) =
        SoleWriter::spawn(0u32, WriterOptions::new(4).queue_wait(Duration::ZERO)).unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let blocker = writer
        .write_async(move |n| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            *n += 1;
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let res = writer.write(|n| {
        *n += 10;
        *n
    });
    assert_eq!(res, Err(QueueError::OutcomeUnknown));

    release_tx.send(()).unwrap();
    assert_eq!(block_on(blocker), Ok(()));
    assert_eq!(bounded_shutdown(handle).unwrap(), 11);
}

#[test]
fn try_write_records_committed_vs_rolled_back_and_keeps_writer_running() {
    let observer = Arc::new(TestObserver::default());
    let (writer, handle) = SoleWriter::spawn(
        10i32,
        WriterOptions::new(4).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    let ok_val: Result<i32, DomainErr> = writer.try_write(|state| {
        *state += 5;
        Ok(*state)
    });
    assert_eq!(ok_val, Ok(15));
    assert_eq!(observer.active(), 0);
    assert_eq!(observer.count(WriteOutcome::Committed), 1);
    assert_eq!(observer.count(WriteOutcome::RolledBack), 0);

    let err_val: Result<i32, DomainErr> = writer.try_write_at(|state, now| {
        assert!(now > UNIX_EPOCH);
        let _ = state;
        Err(DomainErr::Rejected("bad input"))
    });
    assert_eq!(err_val, Err(DomainErr::Rejected("bad input")));
    assert_eq!(observer.active(), 0);
    assert_eq!(observer.count(WriteOutcome::Committed), 1);
    assert_eq!(observer.count(WriteOutcome::RolledBack), 1);
    assert_eq!(observer.durations(), 2);

    // Writer stays healthy for subsequent writes.
    assert_eq!(writer.write(|state| *state), Ok(15));
    assert_eq!(bounded_shutdown(handle).unwrap(), 15);
}

#[test]
fn dropped_pending_write_future_still_completes_and_reports_reply_lost() {
    let observer = Arc::new(TestObserver::default());
    let (writer, handle) = SoleWriter::spawn(
        Vec::<&'static str>::new(),
        WriterOptions::new(4).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let blocker = writer
        .write_async(move |log| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            log.push("first");
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let mut abandoned = writer
        .write_async(|log| {
            log.push("abandoned-future");
            99u32
        })
        .unwrap();
    let (poll, _waker) = poll_once(&mut abandoned);
    assert!(poll.is_pending());
    drop(abandoned);

    release_tx.send(()).unwrap();
    assert_eq!(block_on(blocker), Ok(()));
    let log = bounded_shutdown(handle).unwrap();

    assert_eq!(log, vec!["first", "abandoned-future"]);
    assert_eq!(observer.count(WriteOutcome::Committed), 2);
    assert_eq!(observer.count(WriteOutcome::ReplyLost), 1);
    assert_eq!(observer.active(), 0);
}

#[test]
fn spawn_with_shutdown_runs_hook_after_all_admitted_commands_drain() {
    let (writer, handle) = SoleWriter::spawn_with_shutdown(
        Vec::<&'static str>::new(),
        WriterOptions::new(8),
        |mut log| {
            log.push("shutdown-hook");
            Ok(log)
        },
    )
    .unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let w1 = writer
        .write_async(move |log| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            log.push("w1");
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let w2 = writer
        .write_async(|log| {
            log.push("w2");
        })
        .unwrap();

    let (sd_tx, sd_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = sd_tx.send(handle.shutdown());
    });
    // Wait until admission closes so shutdown is definitely in progress before releasing w1.
    wait_until(
        Duration::from_secs(1),
        || writer.is_closed(),
        "writer admission to close on shutdown",
    );
    release_tx.send(()).unwrap();

    assert_eq!(block_on(w1), Ok(()));
    assert_eq!(block_on(w2), Ok(()));
    let log = sd_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("shutdown timed out")
        .unwrap();
    assert_eq!(log, vec!["w1", "w2", "shutdown-hook"]);
}

#[test]
fn spawn_with_shutdown_propagates_hook_error_and_panic() {
    let (writer, handle) = SoleWriter::spawn_with_shutdown(
        0u32,
        WriterOptions::new(4),
        |_| -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Err(Box::new(FatalErr("flush failed")))
        },
    )
    .unwrap();
    assert_eq!(
        writer.write(|n| {
            *n += 1;
            *n
        }),
        Ok(1)
    );
    match bounded_shutdown(handle) {
        Err(ShutdownError::Fatal(err)) => assert_eq!(err.to_string(), "flush failed"),
        other => panic!("expected ShutdownError::Fatal, got {other:?}"),
    }

    let (writer2, handle2) = SoleWriter::spawn_with_shutdown(
        0u32,
        WriterOptions::new(4),
        |_| -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            panic!("shutdown boom");
        },
    )
    .unwrap();
    assert_eq!(writer2.write(|n| *n), Ok(0));
    assert!(matches!(
        bounded_shutdown(handle2),
        Err(ShutdownError::Panicked)
    ));
}

#[test]
fn abandoned_handle_drop_aborts_unstarted_work_without_blocking() {
    let observer = Arc::new(TestObserver::default());
    let ran_second = Arc::new(AtomicBool::new(false));
    let (writer, handle) = SoleWriter::spawn(
        0u32,
        WriterOptions::new(8).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let running = writer
        .write_async(move |n| {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv();
            *n += 1;
            *n
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let ran_second_flag = Arc::clone(&ran_second);
    let queued_async = writer
        .write_async(move |_| {
            ran_second_flag.store(true, Ordering::Release);
            1u32
        })
        .unwrap();

    let writer_for_thread = writer.clone();
    let (sync_tx, sync_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = sync_tx.send(writer_for_thread.write(|n| *n));
    });
    wait_until(
        Duration::from_secs(1),
        || observer.active() >= 3,
        "all 3 writes to be admitted",
    );

    // Dropping WriterHandle while `running` is still blocked must NOT deadlock,
    // and must immediately wake both unstarted queued commands with OutcomeUnknown.
    drop(handle);
    assert!(writer.is_closed());
    assert_eq!(block_on(queued_async), Err(QueueError::OutcomeUnknown));
    assert_eq!(
        sync_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("queued sync write timed out"),
        Err(QueueError::OutcomeUnknown)
    );
    assert!(!ran_second.load(Ordering::Acquire));

    // Release the running command so the writer thread exits cleanly.
    release_tx.send(()).unwrap();
    assert_eq!(block_on(running), Ok(1));
    assert_eq!(observer.active(), 0);
}

#[test]
fn fatal_command_error_stops_writer_wakes_waiters_and_surfaces_via_shutdown() {
    struct FatalCmd {
        started: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        respond_to: ReplySender<()>,
    }

    impl QueueTask<u32> for FatalCmd {
        fn execute(
            self: Box<Self>,
            cx: &mut WriteContext<'_, u32>,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
            self.started.send(()).unwrap();
            self.release.recv().unwrap();
            cx.finish(WriteOutcome::Failed);
            drop(self.respond_to);
            Err(Box::new(FatalErr("disk unmounted")))
        }
    }

    let observer = Arc::new(TestObserver::default());
    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_ran_clone = Arc::clone(&hook_ran);
    let (writer, handle) = SoleWriter::spawn_with_shutdown(
        0u32,
        WriterOptions::new(8).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
        move |_| {
            hook_ran_clone.store(true, Ordering::Release);
            Ok(())
        },
    )
    .unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let fatal_fut = writer
        .send_task_async(move |respond_to| FatalCmd {
            started: started_tx,
            release: release_rx,
            respond_to,
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let queued_ran = Arc::new(AtomicBool::new(false));
    let queued_ran_clone = Arc::clone(&queued_ran);
    let queued_fut = writer
        .write_async(move |_| {
            queued_ran_clone.store(true, Ordering::Release);
        })
        .unwrap();

    release_tx.send(()).unwrap();

    assert_eq!(block_on(fatal_fut), Err(QueueError::OutcomeUnknown));
    assert_eq!(block_on(queued_fut), Err(QueueError::OutcomeUnknown));
    assert!(!queued_ran.load(Ordering::Acquire));

    wait_until(
        Duration::from_secs(1),
        || handle.is_finished(),
        "writer thread to exit after fatal command",
    );
    assert!(writer.is_closed());
    assert_eq!(writer.write(|n| *n), Err(QueueError::Unavailable));

    match bounded_shutdown(handle) {
        Err(ShutdownError::Fatal(err)) => assert_eq!(err.to_string(), "disk unmounted"),
        other => panic!("expected ShutdownError::Fatal, got {other:?}"),
    }
    assert!(!hook_ran.load(Ordering::Acquire));
    assert_eq!(observer.count(WriteOutcome::Failed), 1);
    assert_eq!(observer.active(), 0);
}

#[test]
fn panic_in_closure_wakes_all_waiters_and_surfaces_as_panicked() {
    let observer = Arc::new(TestObserver::default());
    let (writer, handle) = SoleWriter::spawn(
        0u32,
        WriterOptions::new(8).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let panicker = writer
        .write_async(move |_| -> u32 {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            panic!("boom inside writer closure");
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let waiter_async = writer.write_async(|n| *n).unwrap();
    let writer_clone = writer.clone();
    let (sync_tx, sync_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = sync_tx.send(writer_clone.write(|n| *n));
    });
    wait_until(
        Duration::from_secs(1),
        || observer.active() >= 3,
        "all 3 writes to be admitted before panic",
    );

    release_tx.send(()).unwrap();

    assert_eq!(block_on(panicker), Err(QueueError::OutcomeUnknown));
    assert_eq!(block_on(waiter_async), Err(QueueError::OutcomeUnknown));
    assert_eq!(
        sync_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("sync waiter timed out after panic"),
        Err(QueueError::OutcomeUnknown)
    );

    wait_until(
        Duration::from_secs(1),
        || handle.is_finished(),
        "writer thread to exit after panic",
    );
    assert!(writer.is_closed());
    assert_eq!(writer.write(|n| *n), Err(QueueError::Unavailable));
    assert!(matches!(
        bounded_shutdown(handle),
        Err(ShutdownError::Panicked)
    ));
    assert_eq!(observer.active(), 0);
    assert_eq!(observer.count(WriteOutcome::Committed), 0);
}

#[test]
fn observer_active_guard_barrier_and_drop_active_for_non_transactional_ops() {
    struct CheckpointCmd {
        observer: Arc<TestObserver>,
        respond_to: ReplySender<u32>,
    }

    impl QueueTask<u32> for CheckpointCmd {
        fn execute(
            self: Box<Self>,
            cx: &mut WriteContext<'_, u32>,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
            assert_eq!(self.observer.active(), 1);
            *cx.resource() += 100;
            let value = *cx.resource();
            cx.drop_active();
            // Active guard MUST already be released BEFORE execute returns or replies.
            assert_eq!(self.observer.active(), 0);
            let _ = self.respond_to.send(value);
            Ok(())
        }
    }

    let observer = Arc::new(TestObserver::default());
    let (writer, handle) = SoleWriter::spawn(
        0u32,
        WriterOptions::new(4).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    // Immediately upon receiving a reply, active count and outcome/duration must already be updated.
    for i in 1..=20u32 {
        assert_eq!(
            writer.write(|n| {
                *n += 1;
                *n
            }),
            Ok(i)
        );
        assert_eq!(observer.active(), 0);
        assert_eq!(observer.count(WriteOutcome::Committed), u64::from(i));
        assert_eq!(observer.durations(), u64::from(i));
    }

    // Non-transactional command using `drop_active()` drops active count before reply
    // without incrementing outcomes or durations.
    let obs_clone = Arc::clone(&observer);
    let val = writer
        .send_task(|respond_to| CheckpointCmd {
            observer: obs_clone,
            respond_to,
        })
        .unwrap();
    assert_eq!(val, 120);
    assert_eq!(observer.active(), 0);
    assert_eq!(observer.count(WriteOutcome::Committed), 20);
    assert_eq!(observer.durations(), 20);

    assert_eq!(bounded_shutdown(handle).unwrap(), 120);
}

#[test]
fn reply_channel_supports_blocking_timeout_async_waker_replacement_and_drop_detection() {
    // Dropped receiver causes send to return Err(value).
    let (tx, rx) = reply_channel::<u32>();
    assert!(!tx.is_closed());
    drop(rx);
    assert!(tx.is_closed());
    assert_eq!(tx.send(7), Err(7));

    // Zero timeout and short timeout return Timeout, then succeed once value arrives.
    let (tx, rx) = reply_channel::<&'static str>();
    assert_eq!(rx.recv_timeout(Duration::ZERO), Err(RecvError::Timeout));
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(15)),
        Err(RecvError::Timeout)
    );
    let sender = thread::spawn(move || {
        thread::sleep(Duration::from_millis(15));
        tx.send("hello").unwrap();
    });
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok("hello"));
    sender.join().unwrap();

    // Dropping sender wakes a blocked recv_timeout quickly with RecvError::Closed.
    let (tx, rx) = reply_channel::<u32>();
    let dropper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(10));
        drop(tx);
    });
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(500)),
        Err(RecvError::Closed)
    );
    dropper.join().unwrap();

    // Re-polling ReplyReceiver with a new Waker replaces the stored waker and wakes the new one.
    let (tx, mut rx) = reply_channel::<u32>();
    let (poll_a, waker_a) = poll_once(&mut rx);
    assert!(poll_a.is_pending());
    let (poll_b, waker_b) = poll_once(&mut rx);
    assert!(poll_b.is_pending());
    assert_eq!(waker_a.wakes.load(Ordering::Acquire), 0);
    assert_eq!(waker_b.wakes.load(Ordering::Acquire), 0);
    tx.send(123).unwrap();
    assert_eq!(waker_a.wakes.load(Ordering::Acquire), 0);
    assert_eq!(waker_b.wakes.load(Ordering::Acquire), 1);
    assert_eq!(block_on(rx), Ok(123));

    // Dropped sender wakes Future with RecvError::Closed.
    let (tx, rx) = reply_channel::<u32>();
    let dropper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(10));
        drop(tx);
    });
    assert_eq!(block_on(rx), Err(RecvError::Closed));
    dropper.join().unwrap();
}

#[test]
fn debug_display_and_error_source_formatting() {
    let opts = WriterOptions::new(4)
        .queue_wait(Duration::from_millis(50))
        .thread_name("fmt-test");
    assert!(format!("{opts:?}").contains("WriterOptions"));

    assert!(QueueError::Unavailable.to_string().contains("unavailable"));
    assert!(QueueError::OutcomeUnknown.to_string().contains("unknown"));
    assert!(QueueError::Unavailable.source().is_none());

    assert!(SpawnError::InvalidCapacity.to_string().contains("capacity"));
    assert!(SpawnError::InvalidCapacity.source().is_none());
    let io_err = std::io::Error::other("os thread failed");
    let spawn_io = SpawnError::from(io_err);
    assert!(spawn_io.to_string().contains("os thread failed"));
    assert!(spawn_io.source().is_some());

    let fatal = ShutdownError::Fatal(Box::new(FatalErr("storage dead")));
    assert!(fatal.to_string().contains("storage dead"));
    assert!(fatal.source().is_some());
    assert!(ShutdownError::Panicked.to_string().contains("panicked"));
    assert!(ShutdownError::Panicked.source().is_none());

    let clock = WriterClock::default();
    assert!(format!("{clock:?}").contains("WriterClock"));

    assert!(RecvError::Closed.to_string().contains("closed"));
    assert!(RecvError::Timeout.to_string().contains("timed out"));

    let (tx, rx) = reply_channel::<u32>();
    assert!(format!("{tx:?}").contains("ReplySender"));
    assert!(format!("{rx:?}").contains("ReplyReceiver"));
    let wf = WriteFuture::from(rx);
    assert!(format!("{wf:?}").contains("WriteFuture"));
    drop(tx);
    assert_eq!(block_on(wf), Err(QueueError::OutcomeUnknown));

    let (writer, handle) = SoleWriter::spawn(0u32, opts).unwrap();
    assert!(format!("{writer:?}").contains("SoleWriter"));
    assert!(format!("{handle:?}").contains("WriterHandle"));
    assert_eq!(bounded_shutdown(handle).unwrap(), 0);
}

#[cfg(feature = "test-support")]
#[test]
fn test_support_fill_queue_hold_clock_pin_and_abort_for_test() {
    use std::time::SystemTime;

    struct SlowDropResource {
        log: Vec<(u32, SystemTime)>,
        dropped: Arc<AtomicBool>,
    }

    impl Drop for SlowDropResource {
        fn drop(&mut self) {
            thread::sleep(Duration::from_millis(30));
            self.dropped.store(true, Ordering::Release);
        }
    }

    let observer = Arc::new(TestObserver::default());
    let resource_dropped = Arc::new(AtomicBool::new(false));
    let (writer, handle) = SoleWriter::spawn(
        SlowDropResource {
            log: Vec::new(),
            dropped: Arc::clone(&resource_dropped),
        },
        WriterOptions::new(3).observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
    )
    .unwrap();

    // Clock pinning affects writer.now(), write_at, and write_async_at.
    let pinned_t1 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let pinned_t2 = UNIX_EPOCH + Duration::from_secs(1_700_000_500);
    assert_eq!(writer.clock().pin(Some(pinned_t1)), None);
    assert_eq!(writer.now(), pinned_t1);

    let seen_t1 = writer
        .write_at(|res, now| {
            res.log.push((1, now));
            now
        })
        .unwrap();
    assert_eq!(seen_t1, pinned_t1);

    assert_eq!(writer.clock().pin(Some(pinned_t2)), Some(pinned_t1));
    let seen_t2 = block_on(
        writer
            .write_async_at(|res, now| {
                res.log.push((2, now));
                now
            })
            .unwrap(),
    )
    .unwrap();
    assert_eq!(seen_t2, pinned_t2);

    assert_eq!(writer.clock().pin(None), Some(pinned_t2));
    assert!(writer.now() > pinned_t2);

    // fill_queue reserves all free slots and releases them on Drop (also covers Debug).
    let full = writer.fill_queue();
    assert!(format!("{full:?}").contains("FullQueue"));
    assert!(!writer.is_closed());
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
    drop(full);
    assert_eq!(writer.write(|res| res.log.len()), Ok(2));

    // With 1 queued item in a capacity-3 queue, fill_queue() must reserve only the 2 remaining
    // slots (not all 3), so once the hold releases and that queued item drains, 1 slot opens up
    // even while `partial_guard` is still held.
    let (reached_drain, release_drain) = writer.hold();
    reached_drain.recv_timeout(Duration::from_secs(2)).unwrap();
    let drained_item = writer.write_async(|_| 7u32).unwrap();
    let partial_guard = writer.fill_queue();
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
    release_drain.send(()).unwrap();
    assert_eq!(block_on(drained_item), Ok(7));
    assert_eq!(writer.write(|_| 8u32), Ok(8));
    drop(partial_guard);

    // Hold the writer, enqueue 1 item (len == 1, capacity == 3), fill remaining 2 slots
    // (reserved == 2), then call fill_queue a second time while both len > 0 and reserved > 0
    // (must reserve 0 extra slots). Dropping the first FullQueue must restore exactly 2 slots.
    let (reached, release) = writer.hold();
    reached.recv_timeout(Duration::from_secs(2)).unwrap();

    let queued1 = writer
        .write_async(|res| {
            res.log.push((3, UNIX_EPOCH));
        })
        .unwrap();
    let full1 = writer.fill_queue();
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
    let full2 = writer.fill_queue();
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
    drop(full1);

    // Exactly 2 slots are free again (queue has 1 item + capacity 3).
    let queued2 = writer.write_async(|_| ()).unwrap();
    let queued3 = writer.write_async(|_| ()).unwrap();
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
    drop(full2);

    // abort_for_test cancels the active hold, clears unstarted queued items, AND joins the
    // writer thread synchronously so SlowDropResource::drop has already completed on return.
    bounded_abort(handle);
    assert!(
        resource_dropped.load(Ordering::Acquire),
        "abort_for_test must join writer thread before returning"
    );
    assert!(release.is_closed());
    assert!(writer.is_closed());
    assert_eq!(block_on(queued1), Err(QueueError::OutcomeUnknown));
    assert_eq!(block_on(queued2), Err(QueueError::OutcomeUnknown));
    assert_eq!(block_on(queued3), Err(QueueError::OutcomeUnknown));
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
    assert_eq!(observer.active(), 0);
}

#[test]
fn panicking_observer_on_admitted_does_not_deadlock_or_hang_shutdown() {
    struct PanickingObserver;
    impl WriterObserver for PanickingObserver {
        fn on_admitted(&self) {
            panic!("observer panic in on_admitted");
        }
    }

    let (writer, handle) = SoleWriter::spawn(
        0u32,
        WriterOptions::new(2).observer(Arc::new(PanickingObserver)),
    )
    .unwrap();

    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| writer.write(|s| *s + 1)));
    assert!(res.is_err());

    // Reserved permit must have been released on unwind so shutdown drains and finishes promptly.
    assert_eq!(bounded_shutdown(handle).unwrap(), 0);
}

#[test]
fn typed_sync_and_async_messages_share_order_outcomes_and_shutdown() {
    use sole_writer::{TypedWriter, WriteHandler};
    enum Request {
        Append(u8),
        Reject,
    }
    struct Log(Vec<u8>);
    impl WriteHandler<Request> for Log {
        type Output = usize;
        type Error = QueueError;
        fn handle(
            &mut self,
            message: Request,
            _: std::time::SystemTime,
        ) -> Result<usize, QueueError> {
            match message {
                Request::Append(n) => self.0.push(n),
                Request::Reject => return Err(QueueError::Unavailable),
            }
            Ok(self.0.len())
        }
    }
    let observer = Arc::new(TestObserver::default());
    let writer = TypedWriter::new(
        Log(vec![]),
        WriterOptions::new(4).observer(observer.clone()),
    )
    .unwrap();
    let worker = writer.handle();
    assert_eq!(writer.send(Request::Append(7)), Ok(1));
    assert_eq!(
        block_on(worker.send_async(Request::Reject)),
        Err(QueueError::Unavailable)
    );
    assert_eq!(block_on(worker.send_async(Request::Append(2))), Ok(2));
    assert_eq!(observer.rolled_back.load(Ordering::SeqCst), 1);
    assert_eq!(observer.committed.load(Ordering::SeqCst), 2);
    assert_eq!(writer.shutdown().unwrap().0, [7, 2]);
    assert_eq!(
        worker.send(Request::Append(9)),
        Err(QueueError::Unavailable)
    );
}
