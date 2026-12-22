//! Property-based tests exercising `sole_writer::core::SoleWriter` under randomized
//! concurrent multi-thread workloads without external runtime or database dependencies:
//!
//! 1. Linearizable state transitions, `try_write` ok/err rollback outcomes, and exact
//!    `WriterObserver` accounting across OS threads.
//! 2. Bounded-queue backpressure retries, FIFO ordering, and graceful `shutdown()` drain.
//! 3. Dropped `WriteFuture` completion guarantees and `WriteOutcome::ReplyLost` accounting.

use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering},
        mpsc, Arc, Barrier, Condvar, Mutex,
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

use proptest::prelude::*;
use sole_writer::{
    core::{QueueError, ShutdownError, SoleWriter, WriterHandle, WriterOptions},
    WriteOutcome, WriterObserver,
};

#[derive(Default)]
struct CountingObserver {
    active: AtomicI64,
    committed: AtomicU64,
    rolled_back: AtomicU64,
    failed: AtomicU64,
    rejected: AtomicU64,
    reply_lost: AtomicU64,
    durations: AtomicU64,
}

impl CountingObserver {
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

impl WriterObserver for CountingObserver {
    fn on_admitted(&self) {
        self.active.fetch_add(1, Ordering::AcqRel);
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
}

impl ThreadWaker {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            ready: Mutex::new(false),
            cvar: Condvar::new(),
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

fn bounded_shutdown<Out: Send + 'static>(handle: WriterHandle<Out>) -> Result<Out, ShutdownError> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(handle.shutdown());
    });
    rx.recv_timeout(Duration::from_secs(2))
        .expect("WriterHandle::shutdown timed out")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LedgerOp {
    Deposit { account: u8, amount: u16 },
    DepositAsync { account: u8, amount: u16 },
    TryTransfer { from: u8, to: u8, amount: u16 },
    TryReject { account: u8 },
    EnsureKey { key: u8 },
}

fn ledger_op_strategy() -> impl Strategy<Value = LedgerOp> {
    prop_oneof![
        (0u8..6, 1u16..50).prop_map(|(account, amount)| LedgerOp::Deposit { account, amount }),
        (0u8..6, 1u16..50).prop_map(|(account, amount)| LedgerOp::DepositAsync { account, amount }),
        (0u8..6, 0u8..6, 1u16..40).prop_map(|(from, to, amount)| LedgerOp::TryTransfer {
            from,
            to,
            amount
        }),
        (0u8..6).prop_map(|account| LedgerOp::TryReject { account }),
        (0u8..8).prop_map(|key| LedgerOp::EnsureKey { key }),
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AppliedEvent {
    Deposit { account: u8, amount: i64 },
    Transfer { from: u8, to: u8, amount: i64 },
    EnsureKey { key: u8, id: u64 },
}

#[derive(Debug, Default)]
struct Ledger {
    balances: BTreeMap<u8, i64>,
    keys: BTreeMap<u8, u64>,
    next_id: u64,
    events: Vec<AppliedEvent>,
}

impl Ledger {
    fn apply_event(&mut self, event: AppliedEvent) {
        match event {
            AppliedEvent::Deposit { account, amount } => {
                *self.balances.entry(account).or_insert(0) += amount;
            }
            AppliedEvent::Transfer { from, to, amount } => {
                *self.balances.entry(from).or_insert(0) -= amount;
                *self.balances.entry(to).or_insert(0) += amount;
            }
            AppliedEvent::EnsureKey { key, id } => {
                let entry = self.keys.entry(key).or_insert_with(|| {
                    self.next_id += 1;
                    self.next_id
                });
                assert_eq!(*entry, id);
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum LedgerError {
    Queue(QueueError),
    InsufficientFunds,
    Rejected,
}

impl From<QueueError> for LedgerError {
    fn from(err: QueueError) -> Self {
        Self::Queue(err)
    }
}

#[derive(Default)]
struct ThreadStats {
    committed: u64,
    rolled_back: u64,
    rejected: u64,
    observed_keys: Vec<(u8, u64)>,
}

fn run_op_with_retry(writer: &SoleWriter<Ledger>, op: LedgerOp, stats: &mut ThreadStats) {
    loop {
        match op {
            LedgerOp::Deposit { account, amount } => {
                let amt = i64::from(amount);
                match writer.write(move |ledger| {
                    let event = AppliedEvent::Deposit {
                        account,
                        amount: amt,
                    };
                    ledger.apply_event(event);
                    ledger.events.push(event);
                }) {
                    Ok(()) => {
                        stats.committed += 1;
                        return;
                    }
                    Err(QueueError::Unavailable) => {
                        assert!(!writer.is_closed());
                        stats.rejected += 1;
                        thread::yield_now();
                    }
                    Err(QueueError::OutcomeUnknown) => panic!("unexpected OutcomeUnknown"),
                }
            }
            LedgerOp::DepositAsync { account, amount } => {
                let amt = i64::from(amount);
                match writer.write_async(move |ledger| {
                    let event = AppliedEvent::Deposit {
                        account,
                        amount: amt,
                    };
                    ledger.apply_event(event);
                    ledger.events.push(event);
                }) {
                    Ok(fut) => {
                        block_on(fut).expect("admitted async deposit must complete");
                        stats.committed += 1;
                        return;
                    }
                    Err(QueueError::Unavailable) => {
                        assert!(!writer.is_closed());
                        stats.rejected += 1;
                        thread::yield_now();
                    }
                    Err(QueueError::OutcomeUnknown) => panic!("unexpected OutcomeUnknown"),
                }
            }
            LedgerOp::TryTransfer { from, to, amount } => {
                let amt = i64::from(amount);
                let res: Result<(), LedgerError> = writer.try_write(move |ledger| {
                    let available = ledger.balances.get(&from).copied().unwrap_or(0);
                    if available < amt {
                        return Err(LedgerError::InsufficientFunds);
                    }
                    let event = AppliedEvent::Transfer {
                        from,
                        to,
                        amount: amt,
                    };
                    ledger.apply_event(event);
                    ledger.events.push(event);
                    Ok(())
                });
                match res {
                    Ok(()) => {
                        stats.committed += 1;
                        return;
                    }
                    Err(LedgerError::InsufficientFunds) => {
                        stats.rolled_back += 1;
                        return;
                    }
                    Err(LedgerError::Queue(QueueError::Unavailable)) => {
                        assert!(!writer.is_closed());
                        stats.rejected += 1;
                        thread::yield_now();
                    }
                    Err(other) => panic!("unexpected transfer error: {other:?}"),
                }
            }
            LedgerOp::TryReject { account } => {
                let res: Result<(), LedgerError> = writer.try_write(move |ledger| {
                    // Read state without mutating, then signal rollback.
                    let _ = ledger.balances.get(&account);
                    Err(LedgerError::Rejected)
                });
                match res {
                    Err(LedgerError::Rejected) => {
                        stats.rolled_back += 1;
                        return;
                    }
                    Err(LedgerError::Queue(QueueError::Unavailable)) => {
                        assert!(!writer.is_closed());
                        stats.rejected += 1;
                        thread::yield_now();
                    }
                    other => panic!("unexpected reject result: {other:?}"),
                }
            }
            LedgerOp::EnsureKey { key } => {
                match writer.write(move |ledger| {
                    let id = *ledger.keys.entry(key).or_insert_with(|| {
                        ledger.next_id += 1;
                        ledger.next_id
                    });
                    ledger.events.push(AppliedEvent::EnsureKey { key, id });
                    id
                }) {
                    Ok(id) => {
                        stats.committed += 1;
                        stats.observed_keys.push((key, id));
                        return;
                    }
                    Err(QueueError::Unavailable) => {
                        assert!(!writer.is_closed());
                        stats.rejected += 1;
                        thread::yield_now();
                    }
                    Err(QueueError::OutcomeUnknown) => panic!("unexpected OutcomeUnknown"),
                }
            }
        }
    }
}

proptest! {
    #[test]
    fn concurrent_multithread_linearizability_backpressure_and_observer_accounting(
        capacity in 1usize..=6,
        batches in proptest::collection::vec(proptest::collection::vec(ledger_op_strategy(), 1..=12), 2..=4),
    ) {
        let observer = Arc::new(CountingObserver::default());
        let (writer, handle) = SoleWriter::spawn(
            Ledger::default(),
            WriterOptions::new(capacity)
                .queue_wait(Duration::from_secs(10))
                .observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
        )
        .unwrap();

        let barrier = Arc::new(Barrier::new(batches.len()));
        let mut joins = Vec::with_capacity(batches.len());
        for batch in batches {
            let writer = writer.clone();
            let barrier = Arc::clone(&barrier);
            joins.push(thread::spawn(move || {
                barrier.wait();
                let mut stats = ThreadStats::default();
                for op in batch {
                    run_op_with_retry(&writer, op, &mut stats);
                }
                stats
            }));
        }

        let mut total_committed = 0u64;
        let mut total_rolled_back = 0u64;
        let mut total_rejected = 0u64;
        let mut canonical_ids: BTreeMap<u8, u64> = BTreeMap::new();

        for join in joins {
            let stats = join.join().unwrap();
            total_committed += stats.committed;
            total_rolled_back += stats.rolled_back;
            total_rejected += stats.rejected;
            for (k, id) in stats.observed_keys {
                if let Some(&prev) = canonical_ids.get(&k) {
                    prop_assert_eq!(prev, id);
                } else {
                    canonical_ids.insert(k, id);
                }
            }
        }

        let final_ledger = bounded_shutdown(handle).unwrap();

        // Replay the committed event log from scratch and verify exact linearizable equivalence.
        let mut replayed = Ledger::default();
        for &event in &final_ledger.events {
            replayed.apply_event(event);
        }
        prop_assert_eq!(&final_ledger.balances, &replayed.balances);
        prop_assert_eq!(&final_ledger.keys, &replayed.keys);
        prop_assert_eq!(final_ledger.next_id, replayed.next_id);
        prop_assert_eq!(&final_ledger.keys, &canonical_ids);
        prop_assert_eq!(final_ledger.events.len() as u64, total_committed);

        // No negative balance can ever exist because TryTransfer checks balance atomically.
        for &bal in final_ledger.balances.values() {
            prop_assert!(bal >= 0);
        }

        // Exact observer accounting invariant.
        prop_assert_eq!(observer.active(), 0);
        prop_assert_eq!(observer.count(WriteOutcome::Committed), total_committed);
        prop_assert_eq!(observer.count(WriteOutcome::RolledBack), total_rolled_back);
        prop_assert_eq!(observer.count(WriteOutcome::Rejected), total_rejected);
        prop_assert_eq!(observer.count(WriteOutcome::Failed), 0);
        prop_assert_eq!(observer.count(WriteOutcome::ReplyLost), 0);
        prop_assert_eq!(observer.durations(), total_committed + total_rolled_back);
    }

    #[test]
    fn fifo_drain_and_dropped_futures_complete_in_order_on_shutdown(
        drop_flags in proptest::collection::vec(any::<bool>(), 1..=20),
    ) {
        let observer = Arc::new(CountingObserver::default());
        let capacity = drop_flags.len() + 2;
        let (writer, handle) = SoleWriter::spawn(
            Vec::<usize>::new(),
            WriterOptions::new(capacity)
                .observer(Arc::clone(&observer) as Arc<dyn WriterObserver>),
        )
        .unwrap();

        // Hold the writer on item 0 so all subsequent writes enqueue deterministically.
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let blocker = writer
            .write_async(move |log| {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                log.push(0);
                0usize
            })
            .unwrap();
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let mut kept = Vec::new();
        let mut expected_dropped = 0u64;
        for (idx, should_drop) in drop_flags.iter().copied().enumerate() {
            let seq = idx + 1;
            let mut fut = writer
                .write_async(move |log| {
                    log.push(seq);
                    seq
                })
                .unwrap();
            if should_drop {
                // Poll once before dropping to exercise stored-waker cleanup on Drop.
                let waker = Waker::from(ThreadWaker::new());
                let mut cx = Context::from_waker(&waker);
                prop_assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
                drop(fut);
                expected_dropped += 1;
            } else {
                kept.push((seq, fut));
            }
        }

        // Start graceful shutdown before releasing blocker; admission must close immediately.
        handle.close_admission();
        prop_assert!(writer.is_closed());
        prop_assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));

        let (sd_tx, sd_rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = sd_tx.send(handle.shutdown());
        });
        release_tx.send(()).unwrap();

        prop_assert_eq!(block_on(blocker), Ok(0));
        for (seq, fut) in kept {
            prop_assert_eq!(block_on(fut), Ok(seq));
        }

        let log = sd_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("shutdown timed out")
            .unwrap();
        let expected_log: Vec<usize> = (0..=drop_flags.len()).collect();
        prop_assert_eq!(log, expected_log);
        prop_assert_eq!(observer.active(), 0);
        prop_assert_eq!(
            observer.count(WriteOutcome::Committed),
            (drop_flags.len() + 1) as u64
        );
        prop_assert_eq!(observer.count(WriteOutcome::ReplyLost), expected_dropped);
        prop_assert_eq!(observer.count(WriteOutcome::Rejected), 1);
        prop_assert_eq!(observer.durations(), (drop_flags.len() + 1) as u64);
    }
}
