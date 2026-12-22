//! Zero-SQLite, zero-Tokio integration tests for `sole_writer::durable::generic`.
//!
//! Uses a pure-`std` in-memory `KvStore` with fault-injection hooks to exercise the generic
//! synchronous durable command engine under `--no-default-features --features durable{,test-support}`.
#![cfg(feature = "durable")]

use std::{
    collections::HashMap,
    error::Error as _,
    fmt,
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
        mpsc, Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

use sole_writer::{
    core::{QueueError, ShutdownError, SpawnError, WriteContext, WriterOptions},
    durable::generic::{
        ensure_rollback_safe, open, open_simple, ApplyError, BoxError, DurableCodec, DurableError,
        DurableExecutor, DurableHandle, DurableOpenError, EntryMeta, Outcome, Receipt,
        ReceiptReadError, ReceiptReader, State, SubmitError, MAX_PAYLOAD,
    },
    WriteOutcome,
};
use tempfile::TempDir;
use uuid::Uuid;

#[derive(Debug)]
struct TestErr(&'static str);

impl fmt::Display for TestErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for TestErr {}

type ReceiptRow = (Vec<u8>, Receipt);
type ScriptStep = Option<Result<Option<ReceiptRow>, ReceiptReadError>>;

#[derive(Default)]
struct SharedReceipts {
    rows: Mutex<HashMap<(Uuid, String), ReceiptRow>>,
    /// Scripted read results popped FIFO; `None` falls through to `rows`.
    script: Mutex<Vec<ScriptStep>>,
    read_calls: AtomicUsize,
}

impl SharedReceipts {
    fn insert(&self, id: Uuid, queue: &str, hash: [u8; 32], receipt: Receipt) {
        self.rows
            .lock()
            .unwrap()
            .insert((id, queue.to_owned()), (hash.to_vec(), receipt));
    }

    fn push_script(&self, steps: Vec<ScriptStep>) {
        let mut script = self.script.lock().unwrap();
        // Store reversed so `pop()` yields steps in FIFO order.
        script.clear();
        for step in steps.into_iter().rev() {
            script.push(step);
        }
    }
}

impl ReceiptReader for SharedReceipts {
    fn receipt(
        &self,
        id: Uuid,
        queue: &str,
    ) -> Result<Option<(Vec<u8>, Receipt)>, ReceiptReadError> {
        self.read_calls.fetch_add(1, Ordering::AcqRel);
        if let Some(Some(scripted)) = self.script.lock().unwrap().pop() {
            return scripted;
        }
        Ok(self
            .rows
            .lock()
            .unwrap()
            .get(&(id, queue.to_owned()))
            .cloned())
    }
}

#[derive(Debug, Default)]
struct KvState {
    entries: HashMap<String, String>,
    apply_count: usize,
    ordinary_writes: usize,
}

enum KvOp {
    Put { key: String, val: String },
    FailAlways,
    FailThenSucceed { fail_attempts: u32 },
    Fatal,
    RejectAlsoFails,
}

struct KvCommands {
    queue: &'static str,
}

impl KvCommands {
    fn new(queue: &'static str) -> Self {
        Self { queue }
    }

    fn encode_put(key: &str, val: &str) -> Vec<u8> {
        format!("PUT:{key}={val}").into_bytes()
    }
}

impl DurableCodec for KvCommands {
    type Operation = KvOp;

    fn queue(&self) -> &'static str {
        self.queue
    }

    fn decode(&self, payload: &[u8]) -> Result<Box<KvOp>, BoxError> {
        let text = std::str::from_utf8(payload)?;
        if text == "FAIL_ALWAYS" {
            return Ok(Box::new(KvOp::FailAlways));
        }
        if text == "FATAL" {
            return Ok(Box::new(KvOp::Fatal));
        }
        if text == "REJECT_FAILS" {
            return Ok(Box::new(KvOp::RejectAlsoFails));
        }
        if let Some(rest) = text.strip_prefix("FLAKY:") {
            let n: u32 = rest.parse()?;
            return Ok(Box::new(KvOp::FailThenSucceed { fail_attempts: n }));
        }
        if let Some(rest) = text.strip_prefix("PUT:") {
            if let Some((k, v)) = rest.split_once('=') {
                return Ok(Box::new(KvOp::Put {
                    key: k.to_owned(),
                    val: v.to_owned(),
                }));
            }
        }
        Err(Box::new(TestErr("unknown kv command")))
    }
}

struct KvExecutor {
    receipts: Arc<SharedReceipts>,
    flaky_attempts: AtomicU32,
    reject_fails: AtomicBool,
}

impl KvExecutor {
    fn new(receipts: Arc<SharedReceipts>) -> Self {
        Self {
            receipts,
            flaky_attempts: AtomicU32::new(0),
            reject_fails: AtomicBool::new(false),
        }
    }
}

impl DurableExecutor<KvState, KvOp> for KvExecutor {
    fn apply(
        &self,
        cx: &mut WriteContext<'_, KvState>,
        meta: EntryMeta<'_>,
        operation: &KvOp,
    ) -> Result<(), ApplyError> {
        match operation {
            KvOp::Put { key, val } => {
                let state = cx.resource();
                state.entries.insert(key.clone(), val.clone());
                state.apply_count += 1;
                self.receipts.insert(
                    meta.id,
                    meta.queue,
                    *meta.payload_hash,
                    Receipt {
                        operation_id: meta.id,
                        state: State::Succeeded,
                        error_code: None,
                    },
                );
                cx.finish(WriteOutcome::Committed);
                Ok(())
            }
            KvOp::FailAlways => {
                cx.finish(WriteOutcome::RolledBack);
                Err(ApplyError::Retryable(Box::new(TestErr("transient apply"))))
            }
            KvOp::FailThenSucceed { fail_attempts } => {
                let seen = self.flaky_attempts.fetch_add(1, Ordering::AcqRel);
                if seen < *fail_attempts {
                    cx.finish(WriteOutcome::RolledBack);
                    return Err(ApplyError::Retryable(Box::new(TestErr("flaky attempt"))));
                }
                let state = cx.resource();
                state.entries.insert("flaky".into(), "ok".into());
                state.apply_count += 1;
                self.receipts.insert(
                    meta.id,
                    meta.queue,
                    *meta.payload_hash,
                    Receipt {
                        operation_id: meta.id,
                        state: State::Succeeded,
                        error_code: None,
                    },
                );
                cx.finish(WriteOutcome::Committed);
                Ok(())
            }
            KvOp::Fatal => {
                cx.finish(WriteOutcome::Failed);
                Err(ApplyError::Fatal(Box::new(TestErr("fatal storage fault"))))
            }
            KvOp::RejectAlsoFails => {
                self.reject_fails.store(true, Ordering::Release);
                cx.finish(WriteOutcome::RolledBack);
                Err(ApplyError::Retryable(Box::new(TestErr("apply failed"))))
            }
        }
    }

    fn reject(
        &self,
        cx: &mut WriteContext<'_, KvState>,
        meta: EntryMeta<'_>,
        code: &'static str,
    ) -> Result<(), ApplyError> {
        if self.reject_fails.load(Ordering::Acquire) {
            cx.finish(WriteOutcome::RolledBack);
            return Err(ApplyError::Retryable(Box::new(TestErr(
                "rejection rolled back",
            ))));
        }
        self.receipts.insert(
            meta.id,
            meta.queue,
            *meta.payload_hash,
            Receipt {
                operation_id: meta.id,
                state: State::Rejected,
                error_code: Some(code.to_owned()),
            },
        );
        cx.finish(WriteOutcome::Committed);
        Ok(())
    }
}

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + timeout;
    while !pred() {
        assert!(
            Instant::now() < deadline,
            "timed out after {timeout:?} waiting for {what}"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn bounded_shutdown<Out: Send + 'static>(handle: DurableHandle<Out>) -> Result<Out, ShutdownError> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(handle.shutdown());
    });
    rx.recv_timeout(Duration::from_secs(3))
        .expect("DurableHandle::shutdown timed out")
}

#[test]
fn submit_idempotent_replay_conflict_invalid_and_status() {
    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("kv.store");
    let receipts = Arc::new(SharedReceipts::default());
    let commands = Arc::new(KvCommands::new("kv"));
    let executor = Arc::new(KvExecutor::new(Arc::clone(&receipts)));

    let (writer, producer, handle) = open_simple(
        &base,
        KvState::default(),
        WriterOptions::new(8),
        Arc::clone(&receipts),
        commands,
        executor,
    )
    .unwrap();

    // Invalid inputs rejected before journaling.
    assert!(matches!(
        producer.submit(Uuid::nil(), KvCommands::encode_put("a", "1")),
        Err(SubmitError::Invalid)
    ));
    assert!(matches!(
        producer.submit(Uuid::new_v4(), vec![b'x'; MAX_PAYLOAD + 1]),
        Err(SubmitError::Invalid)
    ));
    assert!(matches!(
        producer.submit(Uuid::new_v4(), b"BAD_COMMAND".to_vec()),
        Err(SubmitError::Invalid)
    ));
    assert_eq!(producer.status(Uuid::new_v4()).unwrap(), None);

    // Exact MAX_PAYLOAD boundary (8192 bytes) is accepted.
    let mut exact_max = b"PUT:max=".to_vec();
    exact_max.resize(MAX_PAYLOAD, b'z');
    assert_eq!(exact_max.len(), MAX_PAYLOAD);
    let max_id = Uuid::new_v4();
    assert_eq!(
        producer.submit(max_id, exact_max).unwrap().state,
        State::Queued
    );
    wait_until(
        Duration::from_secs(2),
        || {
            producer
                .status(max_id)
                .unwrap()
                .is_some_and(|r| r.state == State::Succeeded)
        },
        "MAX_PAYLOAD op to commit",
    );

    // Block writer so we can observe Queued status and pending-index idempotency/conflict.
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let blocker = writer
        .write_async(move |state| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            state.ordinary_writes += 1;
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let op_id = Uuid::new_v4();
    let payload = KvCommands::encode_put("user", "alice");
    let first = producer.submit(op_id, payload.clone()).unwrap();
    assert_eq!(first.state, State::Queued);
    assert_eq!(
        producer.status(op_id).unwrap(),
        Some(Receipt {
            operation_id: op_id,
            state: State::Queued,
            error_code: None,
        })
    );
    // Same ID + same payload while queued returns Queued idempotently.
    assert_eq!(
        producer.submit(op_id, payload.clone()).unwrap().state,
        State::Queued
    );
    // Same ID + different payload while queued returns Conflict.
    assert!(matches!(
        producer.submit(op_id, KvCommands::encode_put("user", "bob")),
        Err(SubmitError::Conflict)
    ));

    // Release blocker and wait for committed receipt.
    release_tx.send(()).unwrap();
    drop(blocker);
    wait_until(
        Duration::from_secs(2),
        || {
            producer
                .status(op_id)
                .unwrap()
                .is_some_and(|r| r.state == State::Succeeded)
        },
        "durable op to commit",
    );

    // Idempotent replay after commit returns Succeeded without re-applying.
    let replay = producer.submit(op_id, payload).unwrap();
    assert_eq!(replay.state, State::Succeeded);
    assert!(matches!(
        producer.submit(op_id, KvCommands::encode_put("user", "charlie")),
        Err(SubmitError::Conflict)
    ));

    let state = bounded_shutdown(handle).unwrap();
    assert_eq!(state.entries.get("user").map(String::as_str), Some("alice"));
    assert_eq!(state.apply_count, 2);
    assert_eq!(state.ordinary_writes, 1);
    ensure_rollback_safe(&base).unwrap();
}

#[test]
fn appender_duplicate_and_conflict_checks_and_handle_drop_aborts() {
    use sha2::{Digest, Sha256};

    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("race.store");
    let receipts = Arc::new(SharedReceipts::default());
    let (writer, producer, handle) = open_simple(
        &base,
        KvState::default(),
        WriterOptions::new(4),
        Arc::clone(&receipts),
        Arc::new(KvCommands::new("race")),
        Arc::new(KvExecutor::new(Arc::clone(&receipts))),
    )
    .unwrap();

    // 1. Duplicate reaching Appender::submit: Producer::prior sees Ok(None), Appender sees matching hash -> Ok(receipt).
    let dup_id = Uuid::new_v4();
    let payload = KvCommands::encode_put("dup", "1");
    let digest: Vec<u8> = Sha256::digest(&payload).to_vec();
    let existing = Receipt {
        operation_id: dup_id,
        state: State::Succeeded,
        error_code: None,
    };
    receipts.push_script(vec![
        Some(Ok(None)),
        Some(Ok(Some((digest.clone(), existing.clone())))),
    ]);
    assert_eq!(producer.submit(dup_id, payload.clone()).unwrap(), existing);

    // 2. Conflict reaching Appender::submit: Producer::prior sees Ok(None), Appender sees mismatched hash -> Conflict.
    let wrong_digest = vec![0xFFu8; 32];
    receipts.push_script(vec![
        Some(Ok(None)),
        Some(Ok(Some((wrong_digest, existing.clone())))),
    ]);
    assert!(matches!(
        producer.submit(dup_id, payload),
        Err(SubmitError::Conflict)
    ));

    // 3. Dropping DurableHandle without shutdown immediately aborts admission & unstarted writes.
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let blocker = writer
        .write_async(move |s| {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv();
            s.ordinary_writes += 1;
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let queued = writer.write_async(|_| 1u32).unwrap();

    drop(handle);
    assert!(writer.is_closed());
    // `DurableHandle::drop` aborts the appender inbox immediately even while the writer thread is
    // still blocked in `blocker`, so `producer.status(...)` must fail immediately.
    assert!(producer.status(Uuid::new_v4()).is_err());
    assert!(matches!(
        producer.submit(Uuid::new_v4(), KvCommands::encode_put("after", "drop")),
        Err(SubmitError::Full)
    ));
    let (q_tx, q_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut fut = Box::pin(queued);
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        if let std::task::Poll::Ready(res) = fut.as_mut().poll(&mut cx) {
            let _ = q_tx.send(res);
        }
    });
    assert_eq!(
        q_rx.recv_timeout(Duration::from_secs(1)).unwrap(),
        Err(QueueError::OutcomeUnknown)
    );
    let _ = release_tx.send(());
    drop(blocker);
}

#[test]
fn shared_capacity_backpressure_with_ordinary_sole_writer_writes() {
    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("cap.store");
    let receipts = Arc::new(SharedReceipts::default());
    let (writer, producer, handle) = open_simple(
        &base,
        KvState::default(),
        WriterOptions::new(2),
        Arc::clone(&receipts),
        Arc::new(KvCommands::new("cap")),
        Arc::new(KvExecutor::new(Arc::clone(&receipts))),
    )
    .unwrap();

    // Hold writer thread on write 0; capacity 2 remains in the shared queue.
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let blocker = writer
        .write_async(move |state| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            state.ordinary_writes += 1;
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    // Occupy slot 1 with an ordinary write and slot 2 with a durable command.
    let ord = writer
        .write_async(|state| {
            state.ordinary_writes += 1;
        })
        .unwrap();
    let durable_id = Uuid::new_v4();
    assert_eq!(
        producer
            .submit(durable_id, KvCommands::encode_put("k", "v"))
            .unwrap()
            .state,
        State::Queued
    );

    // Both ordinary writes AND durable submits must immediately hit backpressure.
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));
    assert!(matches!(
        producer.submit(Uuid::new_v4(), KvCommands::encode_put("k2", "v2")),
        Err(SubmitError::Full)
    ));

    release_tx.send(()).unwrap();
    drop(blocker);
    drop(ord);

    let state = bounded_shutdown(handle).unwrap();
    assert_eq!(state.ordinary_writes, 2);
    assert_eq!(state.apply_count, 1);
    assert_eq!(state.entries.get("k").map(String::as_str), Some("v"));
    ensure_rollback_safe(&base).unwrap();
}

#[test]
fn retry_three_attempts_rejection_rollback_and_restart_replay() {
    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("retry.store");
    let receipts = Arc::new(SharedReceipts::default());

    // 1. Flaky operation succeeds on attempt 3; always-failing op gets "failed" rejection;
    //    reject-fails op keeps its entry in the journal across restart.
    let flaky_id = Uuid::new_v4();
    let fail_id = Uuid::new_v4();
    let keep_id = Uuid::new_v4();
    {
        let (_writer, producer, handle) = open_simple(
            &base,
            KvState::default(),
            WriterOptions::new(8),
            Arc::clone(&receipts),
            Arc::new(KvCommands::new("retry")),
            Arc::new(KvExecutor::new(Arc::clone(&receipts))),
        )
        .unwrap();

        producer.submit(flaky_id, b"FLAKY:2".to_vec()).unwrap();
        producer.submit(fail_id, b"FAIL_ALWAYS".to_vec()).unwrap();
        producer.submit(keep_id, b"REJECT_FAILS".to_vec()).unwrap();

        let state = bounded_shutdown(handle).unwrap();
        assert_eq!(state.entries.get("flaky").map(String::as_str), Some("ok"));
        assert_eq!(state.apply_count, 1);
    }

    // Flaky succeeded; fail_always got rejected with "failed"; keep_id remained in the journal!
    assert_eq!(
        receipts
            .receipt(flaky_id, "retry")
            .unwrap()
            .unwrap()
            .1
            .state,
        State::Succeeded
    );
    let failed_rcpt = receipts.receipt(fail_id, "retry").unwrap().unwrap().1;
    assert_eq!(failed_rcpt.state, State::Rejected);
    assert_eq!(failed_rcpt.error_code.as_deref(), Some("failed"));
    assert!(receipts.receipt(keep_id, "retry").unwrap().is_none());

    // Non-empty journal MUST refuse rollback safety!
    assert!(ensure_rollback_safe(&base).is_err());

    // 2. Restart with a fresh executor where rejection succeeds: `keep_id` replays from disk,
    //    records its rejection receipt, and compacts the journal to 0 bytes!
    struct HealthyRejectExecutor {
        receipts: Arc<SharedReceipts>,
        replayed: Arc<AtomicUsize>,
    }
    impl DurableExecutor<KvState, KvOp> for HealthyRejectExecutor {
        fn apply(
            &self,
            cx: &mut WriteContext<'_, KvState>,
            meta: EntryMeta<'_>,
            _operation: &KvOp,
        ) -> Result<(), ApplyError> {
            self.replayed.fetch_add(1, Ordering::AcqRel);
            self.receipts.insert(
                meta.id,
                meta.queue,
                *meta.payload_hash,
                Receipt {
                    operation_id: meta.id,
                    state: State::Succeeded,
                    error_code: None,
                },
            );
            cx.finish(WriteOutcome::Committed);
            Ok(())
        }
        fn reject(
            &self,
            _cx: &mut WriteContext<'_, KvState>,
            _meta: EntryMeta<'_>,
            _code: &'static str,
        ) -> Result<(), ApplyError> {
            Ok(())
        }
    }

    let replayed = Arc::new(AtomicUsize::new(0));
    {
        let (_writer, _producer, handle) = open_simple(
            &base,
            KvState::default(),
            WriterOptions::new(8),
            Arc::clone(&receipts),
            Arc::new(KvCommands::new("retry")),
            Arc::new(HealthyRejectExecutor {
                receipts: Arc::clone(&receipts),
                replayed: Arc::clone(&replayed),
            }),
        )
        .unwrap();
        let _ = bounded_shutdown(handle).unwrap();
    }
    assert_eq!(replayed.load(Ordering::Acquire), 1);
    assert_eq!(
        receipts.receipt(keep_id, "retry").unwrap().unwrap().1.state,
        State::Succeeded
    );
    ensure_rollback_safe(&base).unwrap();

    // 3. Reopening a third time must NOT double-apply `keep_id`.
    {
        let (_writer, _producer, handle) = open_simple(
            &base,
            KvState::default(),
            WriterOptions::new(8),
            Arc::clone(&receipts),
            Arc::new(KvCommands::new("retry")),
            Arc::new(HealthyRejectExecutor {
                receipts: Arc::clone(&receipts),
                replayed: Arc::clone(&replayed),
            }),
        )
        .unwrap();
        let _ = bounded_shutdown(handle).unwrap();
    }
    assert_eq!(replayed.load(Ordering::Acquire), 1);
}

#[test]
fn transient_receipt_read_backoff_and_corrupt_receipt_fail_closed() {
    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("faults.store");
    let receipts = Arc::new(SharedReceipts::default());
    let (writer, producer, handle) = open_simple(
        &base,
        KvState::default(),
        WriterOptions::new(8),
        Arc::clone(&receipts),
        Arc::new(KvCommands::new("faults")),
        Arc::new(KvExecutor::new(Arc::clone(&receipts))),
    )
    .unwrap();

    // 1. Producer::prior succeeds (Ok(None)), then Appender sees 2 Transient errors and succeeds on retry 3.
    receipts.push_script(vec![
        Some(Ok(None)),
        Some(Err(ReceiptReadError::Transient(Box::new(TestErr(
            "busy 1",
        ))))),
        Some(Err(ReceiptReadError::Transient(Box::new(TestErr(
            "busy 2",
        ))))),
        Some(Ok(None)),
    ]);
    let ok_id = Uuid::new_v4();
    let receipt = producer
        .submit(ok_id, KvCommands::encode_put("retried", "yes"))
        .unwrap();
    assert_eq!(receipt.state, State::Queued);

    // 2. Persistent Transient errors exhaust retries -> SubmitError::Storage, but engine stays alive!
    receipts.push_script(vec![
        Some(Ok(None)),
        Some(Err(ReceiptReadError::Transient(Box::new(TestErr("t1"))))),
        Some(Err(ReceiptReadError::Transient(Box::new(TestErr("t2"))))),
        Some(Err(ReceiptReadError::Transient(Box::new(TestErr("t3"))))),
    ]);
    assert!(matches!(
        producer.submit(Uuid::new_v4(), KvCommands::encode_put("dropped", "no")),
        Err(SubmitError::Storage)
    ));
    assert!(!writer.is_closed());
    assert!(writer
        .write(|s| {
            s.ordinary_writes += 1;
        })
        .is_ok());

    // 3. Corrupt receipt inside Appender fails closed, stopping BOTH appender AND writer!
    receipts.push_script(vec![
        Some(Ok(None)),
        Some(Err(ReceiptReadError::Corrupt(Box::new(TestErr(
            "bad receipt row",
        ))))),
    ]);
    assert!(matches!(
        producer.submit(Uuid::new_v4(), KvCommands::encode_put("corrupt", "x")),
        Err(SubmitError::Storage)
    ));

    wait_until(
        Duration::from_secs(2),
        || handle.is_finished(),
        "both appender and writer to stop on corrupt receipt",
    );
    assert!(writer.is_closed());
    assert_eq!(writer.write(|_| ()), Err(QueueError::Unavailable));

    match bounded_shutdown(handle) {
        Err(ShutdownError::Fatal(err)) => {
            assert!(
                err.to_string().contains("corrupt"),
                "expected corrupt error, got: {err}"
            );
        }
        other => panic!("expected ShutdownError::Fatal on corrupt receipt, got {other:?}"),
    }
}

#[test]
fn fatal_apply_stops_writer_and_surfaces_via_shutdown() {
    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("fatal.store");
    let receipts = Arc::new(SharedReceipts::default());
    let (writer, producer, handle) = open(
        &base,
        KvState::default(),
        WriterOptions::new(4),
        Arc::clone(&receipts),
        Arc::new(KvCommands::new("fatal")),
        Arc::new(KvExecutor::new(Arc::clone(&receipts))),
        |state| Ok(state.apply_count),
    )
    .unwrap();

    producer.submit(Uuid::new_v4(), b"FATAL".to_vec()).unwrap();
    wait_until(
        Duration::from_secs(2),
        || handle.is_finished(),
        "writer and appender to exit after fatal apply",
    );
    assert!(writer.is_closed());
    match bounded_shutdown(handle) {
        Err(ShutdownError::Fatal(err)) => assert!(err.to_string().contains("fatal storage fault")),
        other => panic!("expected ShutdownError::Fatal, got {other:?}"),
    }
}

#[test]
fn open_validation_rollback_safe_and_error_formatting() {
    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("fmt.store");
    // Missing .queues directory is rollback-safe.
    ensure_rollback_safe(&base).unwrap();

    let receipts = Arc::new(SharedReceipts::default());
    let err = open_simple(
        &base,
        KvState::default(),
        WriterOptions::new(0),
        Arc::clone(&receipts),
        Arc::new(KvCommands::new("fmt")),
        Arc::new(KvExecutor::new(Arc::clone(&receipts))),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        DurableOpenError::Spawn(SpawnError::InvalidCapacity)
    ));
    assert!(err.source().is_some());
    assert!(err.to_string().contains("spawn"));

    // Formatting & source checks across error/meta/handle types.
    let tr = ReceiptReadError::Transient(Box::new(TestErr("t")));
    assert!(tr.to_string().contains("transient"));
    assert!(tr.source().is_some());
    let cr = ReceiptReadError::Corrupt(Box::new(TestErr("c")));
    assert!(cr.to_string().contains("corrupt"));
    assert!(cr.source().is_some());

    let ra = ApplyError::Retryable(Box::new(TestErr("r")));
    assert!(ra.to_string().contains("retryable"));
    assert!(ra.source().is_some());
    let fa = ApplyError::Fatal(Box::new(TestErr("f")));
    assert!(fa.to_string().contains("fatal"));
    assert!(fa.source().is_some());

    let dj = DurableOpenError::from(DurableError::from(std::io::Error::other("io")));
    assert!(dj.to_string().contains("journal"));
    assert!(dj.source().is_some());
    let dr = DurableOpenError::from(ReceiptReadError::Transient(Box::new(TestErr("rcpt"))));
    assert!(dr.to_string().contains("receipt"));
    assert!(dr.source().is_some());
    let di = DurableOpenError::Invalid("bad state".into());
    assert!(di.to_string().contains("bad state"));
    assert!(di.source().is_none());

    let meta = EntryMeta {
        id: Uuid::new_v4(),
        queue: "fmt",
        payload_hash: &[0u8; 32],
        now: std::time::SystemTime::UNIX_EPOCH,
    };
    assert!(format!("{meta:?}").contains("EntryMeta"));
    let _ = Outcome::Succeeded;
    let _ = Outcome::Rejected("bad");

    let (_writer, producer, handle) = open_simple(
        &base,
        KvState::default(),
        WriterOptions::new(4),
        Arc::clone(&receipts),
        Arc::new(KvCommands::new("fmt")),
        Arc::new(KvExecutor::new(Arc::clone(&receipts))),
    )
    .unwrap();
    assert!(format!("{producer:?}").contains("Producer"));
    assert!(format!("{handle:?}").contains("DurableHandle"));
    handle.close_admission();
    assert!(matches!(
        producer.submit(Uuid::new_v4(), KvCommands::encode_put("a", "1")),
        Err(SubmitError::Full)
    ));
    let _ = bounded_shutdown(handle).unwrap();
}

#[cfg(feature = "test-support")]
#[test]
fn test_support_abort_preserves_uncompacted_journal_and_replays_on_reopen() {
    use sha2::{Digest, Sha256};
    use sole_writer::durable::generic::{directory, journal_path};

    struct SlowDropKv {
        dropped: Arc<AtomicBool>,
    }

    impl Drop for SlowDropKv {
        fn drop(&mut self) {
            thread::sleep(Duration::from_millis(30));
            self.dropped.store(true, Ordering::Release);
        }
    }

    struct SlowDropExecutor;
    impl DurableExecutor<SlowDropKv, KvOp> for SlowDropExecutor {
        fn apply(
            &self,
            cx: &mut WriteContext<'_, SlowDropKv>,
            meta: EntryMeta<'_>,
            operation: &KvOp,
        ) -> Result<(), ApplyError> {
            let _ = (cx, meta, operation);
            Ok(())
        }
        fn reject(
            &self,
            cx: &mut WriteContext<'_, SlowDropKv>,
            meta: EntryMeta<'_>,
            code: &'static str,
        ) -> Result<(), ApplyError> {
            let _ = (cx, meta, code);
            Ok(())
        }
    }

    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("crash.store");
    let receipts = Arc::new(SharedReceipts::default());
    let op_id = Uuid::new_v4();
    let payload = KvCommands::encode_put("crash", "recovered");
    let resource_dropped = Arc::new(AtomicBool::new(false));

    {
        let (writer, producer, handle) = open(
            &base,
            SlowDropKv {
                dropped: Arc::clone(&resource_dropped),
            },
            WriterOptions::new(4),
            Arc::clone(&receipts),
            Arc::new(KvCommands::new("crash")),
            Arc::new(SlowDropExecutor),
            |_| Ok(()),
        )
        .unwrap();

        let (reached, _release) = writer.hold();
        reached.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(
            producer.submit(op_id, payload.clone()).unwrap().state,
            State::Queued
        );
        handle.abort_for_test();
        // `abort_for_test` must synchronously join the writer thread before returning.
        assert!(
            resource_dropped.load(Ordering::Acquire),
            "abort_for_test did not wait for writer thread to drop resource"
        );
    }

    assert!(directory(&base).unwrap().exists());
    let wal = journal_path(&base, "crash").unwrap();
    let wal_bytes = std::fs::read(&wal).unwrap();
    assert!(!wal_bytes.is_empty());
    assert!(ensure_rollback_safe(&base).is_err());

    // Opening with a mismatched committed receipt for the journaled entry MUST fail closed.
    let bad_receipts = Arc::new(SharedReceipts::default());
    bad_receipts.insert(
        op_id,
        "crash",
        [0xBBu8; 32],
        Receipt {
            operation_id: op_id,
            state: State::Succeeded,
            error_code: None,
        },
    );
    assert!(matches!(
        open_simple(
            &base,
            KvState::default(),
            WriterOptions::new(4),
            bad_receipts,
            Arc::new(KvCommands::new("crash")),
            Arc::new(KvExecutor::new(Arc::clone(&receipts))),
        ),
        Err(DurableOpenError::Invalid(_))
    ));

    // Opening with a matching committed receipt skips replay and compacts the journal cleanly.
    let matching_receipts = Arc::new(SharedReceipts::default());
    let digest: [u8; 32] = Sha256::digest(&payload).into();
    matching_receipts.insert(
        op_id,
        "crash",
        digest,
        Receipt {
            operation_id: op_id,
            state: State::Succeeded,
            error_code: None,
        },
    );
    {
        let (_writer, _producer, handle) = open_simple(
            &base,
            KvState::default(),
            WriterOptions::new(4),
            Arc::clone(&matching_receipts),
            Arc::new(KvCommands::new("crash")),
            Arc::new(KvExecutor::new(Arc::clone(&matching_receipts))),
        )
        .unwrap();
        let state = bounded_shutdown(handle).unwrap();
        assert_eq!(state.apply_count, 0);
        assert_eq!(std::fs::metadata(&wal).unwrap().len(), 0);
    }

    // Restore the uncompacted WAL bytes and reopen with empty receipts -> replays once & compacts.
    std::fs::write(&wal, &wal_bytes).unwrap();
    let (_writer, _producer, handle) = open_simple(
        &base,
        KvState::default(),
        WriterOptions::new(4),
        Arc::clone(&receipts),
        Arc::new(KvCommands::new("crash")),
        Arc::new(KvExecutor::new(Arc::clone(&receipts))),
    )
    .unwrap();
    let state = bounded_shutdown(handle).unwrap();
    assert_eq!(
        state.entries.get("crash").map(String::as_str),
        Some("recovered")
    );
    assert_eq!(state.apply_count, 1);
    assert_eq!(std::fs::metadata(&wal).unwrap().len(), 0);
    ensure_rollback_safe(&base).unwrap();
}

#[cfg(feature = "test-support")]
#[test]
fn test_support_full_queue_recheck_handles_matching_and_conflicting_receipts() {
    use sha2::{Digest, Sha256};

    let tmp = TempDir::new().unwrap();
    let base = tmp.path().join("recheck.store");
    let receipts = Arc::new(SharedReceipts::default());
    let (writer, producer, handle) = open_simple(
        &base,
        KvState::default(),
        WriterOptions::new(2),
        Arc::clone(&receipts),
        Arc::new(KvCommands::new("recheck")),
        Arc::new(KvExecutor::new(Arc::clone(&receipts))),
    )
    .unwrap();

    // Fill the writer queue so `try_reserve_permit()` returns None and hits the receipt recheck.
    let _full = writer.fill_queue();
    let id = Uuid::new_v4();
    let payload = KvCommands::encode_put("race", "done");
    let digest = Sha256::digest(&payload).to_vec();
    let committed = Receipt {
        operation_id: id,
        state: State::Succeeded,
        error_code: None,
    };

    // First read (prior) -> None, recheck read -> matching hash -> returns committed receipt!
    receipts.push_script(vec![
        Some(Ok(None)),
        Some(Ok(Some((digest, committed.clone())))),
    ]);
    assert_eq!(producer.submit(id, payload.clone()).unwrap(), committed);

    // First read (prior) -> None, recheck read -> wrong hash -> returns Conflict!
    receipts.push_script(vec![
        Some(Ok(None)),
        Some(Ok(Some((vec![0xAAu8; 32], committed)))),
    ]);
    assert!(matches!(
        producer.submit(id, payload),
        Err(SubmitError::Conflict)
    ));

    drop(_full);
    let _ = bounded_shutdown(handle).unwrap();
}

#[test]
fn typed_durable_replays_failed_write_and_preserves_receipt_identity() {
    use sole_writer::durable::generic::{DurableHandler, DurableWriter};

    struct Store {
        receipts: Arc<SharedReceipts>,
        fail: bool,
        applied: Vec<u8>,
    }
    impl DurableHandler for Store {
        const QUEUE: &'static str = "typed";
        type Message = u8;

        fn encode(message: &u8) -> Result<Vec<u8>, BoxError> {
            if *message == 0 {
                return Err("invalid".into());
            }
            Ok(vec![*message])
        }

        fn decode(bytes: &[u8]) -> Result<u8, BoxError> {
            match bytes {
                [message] => Ok(*message),
                _ => Err("invalid".into()),
            }
        }

        fn receipt_reader(&self) -> impl ReceiptReader {
            let receipts = self.receipts.clone();
            move |id, queue: &str| receipts.receipt(id, queue)
        }

        fn apply(&mut self, meta: EntryMeta<'_>, message: &u8) -> Result<(), ApplyError> {
            if self.fail {
                return Err(ApplyError::Fatal("simulated failure".into()));
            }
            self.applied.push(*message);
            self.receipts.insert(
                meta.id,
                meta.queue,
                *meta.payload_hash,
                Receipt {
                    operation_id: meta.id,
                    state: State::Succeeded,
                    error_code: None,
                },
            );
            Ok(())
        }

        fn reject(&mut self, _: EntryMeta<'_>, _: &'static str) -> Result<(), ApplyError> {
            panic!("unexpected rejection")
        }
    }
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("store.dat");
    let receipts = Arc::new(SharedReceipts::default());
    let start = |fail| {
        DurableWriter::new(
            &path,
            Store {
                receipts: receipts.clone(),
                fail,
                applied: vec![],
            },
            WriterOptions::new(4),
        )
        .unwrap()
    };
    let id = Uuid::new_v4();
    let first = start(true);
    assert!(matches!(first.submit(id, 0), Err(SubmitError::Invalid)));
    assert!(first.status(id).unwrap().is_none());
    first.submit(id, 42).unwrap();
    assert!(first.shutdown().is_err());

    let second = start(false);
    let worker = second.handle();
    assert_eq!(
        worker.ordinary().write(|s| s.applied.clone()).unwrap(),
        [42]
    );
    assert_eq!(second.status(id).unwrap().unwrap().state, State::Succeeded);
    assert_eq!(worker.submit(id, 42).unwrap().state, State::Succeeded);
    assert!(matches!(worker.submit(id, 43), Err(SubmitError::Conflict)));
    assert_eq!(second.shutdown().unwrap().applied, [42]);
}

#[test]
fn typed_retry_keeps_one_active_admission_until_completion() {
    use sole_writer::{
        durable::generic::{DurableHandler, DurableWriter},
        WriterObserver,
    };

    #[derive(Default)]
    struct Metrics {
        active: AtomicUsize,
        durations: AtomicUsize,
        outcomes: Mutex<Vec<WriteOutcome>>,
    }
    impl WriterObserver for Metrics {
        fn on_admitted(&self) {
            self.active.fetch_add(1, Ordering::SeqCst);
        }
        fn on_active_done(&self) {
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
        fn on_duration(&self, _: Duration) {
            self.durations.fetch_add(1, Ordering::SeqCst);
        }
        fn on_outcome(&self, outcome: WriteOutcome) {
            self.outcomes.lock().unwrap().push(outcome);
        }
    }

    struct Retrying {
        attempts: usize,
        metrics: Arc<Metrics>,
        receipts: Arc<SharedReceipts>,
    }
    impl DurableHandler for Retrying {
        const QUEUE: &'static str = "retry";
        type Message = ();

        fn encode(_: &()) -> Result<Vec<u8>, BoxError> {
            Ok(vec![1])
        }
        fn decode(_: &[u8]) -> Result<(), BoxError> {
            Ok(())
        }
        fn receipt_reader(&self) -> impl ReceiptReader {
            let receipts = self.receipts.clone();
            move |id, queue: &str| receipts.receipt(id, queue)
        }
        fn apply(&mut self, meta: EntryMeta<'_>, _: &()) -> Result<(), ApplyError> {
            self.attempts += 1;
            if self.attempts == 1 {
                return Err(ApplyError::Retryable("try again".into()));
            }
            // Inspect from inside the second attempt, before it can commit.
            assert_eq!(self.metrics.active.load(Ordering::SeqCst), 1);
            assert_eq!(self.metrics.durations.load(Ordering::SeqCst), 0);
            self.receipts.insert(
                meta.id,
                meta.queue,
                *meta.payload_hash,
                Receipt {
                    operation_id: meta.id,
                    state: State::Succeeded,
                    error_code: None,
                },
            );
            Ok(())
        }
        fn reject(&mut self, _: EntryMeta<'_>, _: &'static str) -> Result<(), ApplyError> {
            panic!("unexpected rejection")
        }
    }
    let dir = TempDir::new().unwrap();
    let metrics = Arc::new(Metrics::default());
    let handler = Retrying {
        attempts: 0,
        metrics: metrics.clone(),
        receipts: Arc::default(),
    };
    let writer = DurableWriter::new(
        dir.path().join("retry.dat"),
        handler,
        WriterOptions::new(4).observer(metrics.clone()),
    )
    .unwrap();
    writer.submit(Uuid::new_v4(), ()).unwrap();
    assert_eq!(writer.shutdown().unwrap().attempts, 2);
    assert_eq!(metrics.active.load(Ordering::SeqCst), 0);
    assert_eq!(metrics.durations.load(Ordering::SeqCst), 1);
    assert_eq!(*metrics.outcomes.lock().unwrap(), [WriteOutcome::Committed]);
}
