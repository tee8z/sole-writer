//! Integration tests for the `rusqlite` SQLite backend (`sole_writer::rusqlite`).
#![cfg(feature = "rusqlite")]

use std::{
    error::Error as StdError,
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc, Mutex,
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

use rusqlite::{Connection, OpenFlags};
use sole_writer::{
    core::{QueueError, SpawnError},
    rusqlite::{
        decode, is_sqlite_busy, Database, OpenError, ReadError, ReadOnlyDatabase, ShutdownError,
        WriteError, Writer,
    },
    CheckpointMode, NoopObserver, OpenOptions, WriteOutcome, WriterObserver,
};
use tempfile::TempDir;

#[derive(Default)]
struct RecordingObserver {
    admitted: AtomicUsize,
    active_done: AtomicUsize,
    durations: AtomicUsize,
    outcomes: Mutex<Vec<WriteOutcome>>,
}

impl RecordingObserver {
    fn outcomes(&self) -> Vec<WriteOutcome> {
        self.outcomes.lock().unwrap().clone()
    }

    fn count(&self, target: WriteOutcome) -> usize {
        self.outcomes
            .lock()
            .unwrap()
            .iter()
            .filter(|&&o| o == target)
            .count()
    }

    fn active_balance(&self) -> isize {
        self.admitted.load(Ordering::SeqCst) as isize
            - self.active_done.load(Ordering::SeqCst) as isize
    }
}

impl WriterObserver for RecordingObserver {
    fn on_admitted(&self) {
        self.admitted.fetch_add(1, Ordering::SeqCst);
    }

    fn on_active_done(&self) {
        self.active_done.fetch_add(1, Ordering::SeqCst);
    }

    fn on_outcome(&self, outcome: WriteOutcome) {
        self.outcomes.lock().unwrap().push(outcome);
    }

    fn on_duration(&self, _elapsed: Duration) {
        self.durations.fetch_add(1, Ordering::SeqCst);
    }
}

struct ThreadWaker(thread::Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => thread::park(),
        }
    }
}

fn open_test_db(options: OpenOptions, observer: Arc<dyn WriterObserver>) -> (Database, Writer) {
    Database::open(
        options,
        |conn| -> rusqlite::Result<()> {
            conn.execute_batch(
                "CREATE TABLE log (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    val TEXT NOT NULL
                );
                CREATE TABLE scratch (
                    tag TEXT NOT NULL
                );",
            )
        },
        observer,
    )
    .expect("open rusqlite database")
}

fn shutdown_bounded(writer: Writer) -> Result<(), ShutdownError> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(writer.shutdown());
    });
    rx.recv_timeout(Duration::from_secs(2))
        .expect("writer.shutdown() timed out")
}

#[test]
fn helpers_decode_and_is_sqlite_busy() {
    assert_eq!(decode::<u64>("42").unwrap(), 42);
    let err = decode::<u64>("not-a-number").unwrap_err();
    assert!(matches!(
        err,
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, _)
    ));

    let busy = rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error {
            code: rusqlite::ErrorCode::DatabaseBusy,
            extended_code: 5,
        },
        None,
    );
    let busy_snapshot = rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error {
            code: rusqlite::ErrorCode::Unknown,
            extended_code: 5 | (2 << 8),
        },
        None,
    );
    let locked = rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error {
            code: rusqlite::ErrorCode::DatabaseLocked,
            extended_code: 6,
        },
        None,
    );
    let constraint = rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error {
            code: rusqlite::ErrorCode::ConstraintViolation,
            extended_code: 19,
        },
        None,
    );
    assert!(is_sqlite_busy(&busy));
    assert!(is_sqlite_busy(&busy_snapshot));
    assert!(is_sqlite_busy(&locked));
    assert!(!is_sqlite_busy(&constraint));
    assert!(!is_sqlite_busy(&rusqlite::Error::QueryReturnedNoRows));
}

#[test]
fn open_validates_options_and_creates_nested_parent_dir() {
    let tmp = TempDir::new().unwrap();
    let bad_cap = Database::open(
        OpenOptions::new(tmp.path().join("a.db"), 0),
        |_| Ok::<(), rusqlite::Error>(()),
        Arc::new(NoopObserver),
    );
    assert!(matches!(bad_cap, Err(OpenError::InvalidOption(_))));

    let bad_readers = Database::open(
        OpenOptions::new(tmp.path().join("b.db"), 4).reader_max_connections(0),
        |_| Ok::<(), rusqlite::Error>(()),
        Arc::new(NoopObserver),
    );
    assert!(matches!(bad_readers, Err(OpenError::InvalidOption(_))));

    let nested = tmp.path().join("nested/deep/test.db");
    let (db, writer) = open_test_db(OpenOptions::new(&nested, 4), Arc::new(NoopObserver));
    assert!(nested.exists());
    assert!(db.is_ready());
    shutdown_bounded(writer).unwrap();

    let bad_ro = ReadOnlyDatabase::open(&nested, 0);
    assert!(matches!(bad_ro, Err(OpenError::InvalidOption(_))));
}

#[test]
fn fifo_ordering_and_concurrent_writers() {
    let tmp = TempDir::new().unwrap();
    let observer = Arc::new(RecordingObserver::default());
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("fifo.db"), 64).queue_wait(Duration::from_secs(10)),
        observer.clone(),
    );

    // 1. Strict FIFO while blocked behind a gate write.
    let (gate_entered_tx, gate_entered_rx) = mpsc::channel();
    let (gate_release_tx, gate_release_rx) = mpsc::channel();
    let db_gate = db.clone();
    let gate_handle = thread::spawn(move || {
        db_gate
            .write::<_, WriteError, _>(move |tx, _| {
                gate_entered_tx.send(()).unwrap();
                gate_release_rx.recv().unwrap();
                tx.execute("INSERT INTO log(val) VALUES (?1)", ["gate"])?;
                Ok(())
            })
            .unwrap();
    });
    gate_entered_rx.recv().unwrap();

    // Admit items 0..5 deterministically in exact order via polled `write_async` futures while
    // `gate` holds the writer thread (no sleep-based thread scheduling assumptions).
    type BoxWriteFuture = Pin<Box<dyn Future<Output = Result<(), WriteError>>>>;
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut ordered_futures: Vec<BoxWriteFuture> = (0..5)
        .map(|i| {
            let db_i = db.clone();
            let mut fut: BoxWriteFuture = Box::pin(async move {
                db_i.write_async::<_, WriteError, _>(move |tx, _| {
                    tx.execute("INSERT INTO log(val) VALUES (?1)", [format!("seq-{i}")])?;
                    Ok(())
                })
                .await
            });
            // First poll synchronously admits the write into the bounded FIFO queue.
            assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
            fut
        })
        .collect();

    gate_release_tx.send(()).unwrap();
    gate_handle.join().unwrap();
    for fut in ordered_futures.drain(..) {
        block_on(fut).unwrap();
    }

    let vals: Vec<String> = db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT val FROM log ORDER BY seq")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap();
    assert_eq!(
        vals,
        vec!["gate", "seq-0", "seq-1", "seq-2", "seq-3", "seq-4"]
    );

    // 2. Concurrent writer fan-out across 8 OS threads.
    let mut threads = Vec::new();
    for t in 0..8 {
        let mutations = db.mutations().clone();
        threads.push(thread::spawn(move || {
            for k in 0..10 {
                mutations
                    .write::<_, WriteError, _>(move |tx, _| {
                        tx.execute("INSERT INTO log(val) VALUES (?1)", [format!("t{t}-k{k}")])?;
                        Ok(())
                    })
                    .unwrap();
            }
        }));
    }
    for t in threads {
        t.join().unwrap();
    }

    let total: i64 = db
        .read(|conn| conn.query_row("SELECT count(*) FROM log", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(total, 86);
    assert_eq!(observer.count(WriteOutcome::Committed), 86);
    assert_eq!(observer.active_balance(), 0);

    shutdown_bounded(writer).unwrap();
}

#[test]
fn full_queue_unavailable_vs_shutdown_unavailable() {
    let tmp = TempDir::new().unwrap();
    let observer = Arc::new(RecordingObserver::default());
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("full.db"), 1).queue_wait(Duration::from_secs(5)),
        observer.clone(),
    );

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let db_hold = db.clone();
    let hold = thread::spawn(move || {
        db_hold
            .write::<_, WriteError, _>(move |tx, _| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                tx.execute("INSERT INTO log(val) VALUES ('first')", [])?;
                Ok(())
            })
            .unwrap();
    });
    entered_rx.recv().unwrap();

    // Deterministically occupy the single remaining queue slot via a polled `write_async` future.
    let mut queued_fut = Box::pin(db.write_async::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('second')", [])?;
        Ok(())
    }));
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(
        Pin::as_mut(&mut queued_fut).poll(&mut cx),
        Poll::Pending
    ));

    // Queue is now full while the writer is still open.
    let res = db.write::<_, WriteError, _>(|_, _| Ok(()));
    assert!(matches!(res, Err(WriteError::Unavailable)));
    assert!(!db.is_closed(), "queue full must not report is_closed");
    assert_eq!(observer.count(WriteOutcome::Rejected), 1);

    release_tx.send(()).unwrap();
    hold.join().unwrap();
    block_on(queued_fut).unwrap();

    shutdown_bounded(writer).unwrap();
    assert!(db.is_closed());
    let after_shutdown = db.write::<_, WriteError, _>(|_, _| Ok(()));
    assert!(matches!(after_shutdown, Err(WriteError::Unavailable)));
    assert!(db.is_closed());
}

#[test]
fn bounded_queue_wait_returns_outcome_unknown_while_admitted_write_commits_and_reports_reply_lost()
{
    let tmp = TempDir::new().unwrap();
    let observer = Arc::new(RecordingObserver::default());
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("wait.db"), 4).queue_wait(Duration::from_millis(40)),
        observer.clone(),
    );

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let db_hold = db.clone();
    let hold = thread::spawn(move || {
        db_hold
            .write::<_, WriteError, _>(move |tx, _| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                tx.execute("INSERT INTO log(val) VALUES ('blocker')", [])?;
                Ok(())
            })
            .unwrap();
    });
    entered_rx.recv().unwrap();

    // This write is admitted into the queue, but `queue_wait` (40ms) elapses before it starts.
    let res = db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('admitted-after-timeout')", [])?;
        Ok(())
    });
    assert!(matches!(res, Err(WriteError::OutcomeUnknown)));

    // Release the blocker: the timed-out write STILL runs and commits, recording ReplyLost.
    release_tx.send(()).unwrap();
    hold.join().unwrap();
    shutdown_bounded(writer).unwrap();

    // Reopen read-only to confirm both rows committed durably.
    let ro = ReadOnlyDatabase::open(&tmp.path().join("wait.db"), 1).unwrap();
    let vals: Vec<String> = ro
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT val FROM log ORDER BY seq")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap();
    assert_eq!(vals, vec!["blocker", "admitted-after-timeout"]);
    ro.close();

    assert_eq!(observer.count(WriteOutcome::Committed), 2);
    assert_eq!(observer.count(WriteOutcome::ReplyLost), 1);
    assert_eq!(observer.active_balance(), 0);
}

#[derive(Debug)]
enum CustomDomainError {
    Rejected,
    Write(WriteError),
}

impl fmt::Display for CustomDomainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected => f.write_str("rejected"),
            Self::Write(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for CustomDomainError {}

impl From<WriteError> for CustomDomainError {
    fn from(err: WriteError) -> Self {
        Self::Write(err)
    }
}

impl From<rusqlite::Error> for CustomDomainError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Write(WriteError::Database(err))
    }
}

#[test]
fn rollback_on_domain_and_sql_error_keeps_writer_alive() {
    let tmp = TempDir::new().unwrap();
    let observer = Arc::new(RecordingObserver::default());
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("rb.db"), 4),
        observer.clone(),
    );

    // Domain error rolls back multi-statement write cleanly.
    let err = db.write::<(), CustomDomainError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('should-rollback')", [])?;
        tx.execute("INSERT INTO scratch(tag) VALUES ('also-rollback')", [])?;
        Err(CustomDomainError::Rejected)
    });
    assert!(matches!(err, Err(CustomDomainError::Rejected)));

    // SQL error inside the transaction also rolls back cleanly and keeps writer alive.
    let sql_err = db.write::<(), WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('sql-rollback')", [])?;
        tx.execute("INSERT INTO nonexistent_table(x) VALUES (1)", [])?;
        Ok(())
    });
    assert!(matches!(sql_err, Err(WriteError::Database(_))));

    // Subsequent write commits cleanly.
    db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('survivor')", [])?;
        Ok(())
    })
    .unwrap();

    let log_vals: Vec<String> = db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT val FROM log ORDER BY seq")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap();
    let scratch_count: i64 = db
        .read(|conn| conn.query_row("SELECT count(*) FROM scratch", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(log_vals, vec!["survivor"]);
    assert_eq!(scratch_count, 0);
    assert_eq!(observer.count(WriteOutcome::RolledBack), 2);
    assert_eq!(observer.count(WriteOutcome::Committed), 1);

    shutdown_bounded(writer).unwrap();
}

#[test]
fn graceful_shutdown_drains_admitted_work_and_removes_wal_file() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("wal-clean.db");
    let wal_path = tmp.path().join("wal-clean.db-wal");

    let (db, writer) = open_test_db(
        OpenOptions::new(&path, 16).queue_wait(Duration::from_secs(10)),
        Arc::new(NoopObserver),
    );

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let db_hold = db.clone();
    let hold = thread::spawn(move || {
        db_hold
            .write::<_, WriteError, _>(move |tx, _| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                tx.execute("INSERT INTO log(val) VALUES ('first')", [])?;
                Ok(())
            })
            .unwrap();
    });
    entered_rx.recv().unwrap();

    // Queue a write behind the active hold, then initiate shutdown before releasing.
    let db_drained = db.clone();
    let drained = thread::spawn(move || {
        db_drained
            .write::<_, WriteError, _>(|tx, _| {
                tx.execute("INSERT INTO log(val) VALUES ('drained')", [])?;
                Ok(())
            })
            .unwrap();
    });
    thread::sleep(Duration::from_millis(25));

    let (shutdown_tx, shutdown_rx) = mpsc::channel();
    let shutdown_handle = thread::spawn(move || {
        let _ = shutdown_tx.send(writer.shutdown());
    });
    thread::sleep(Duration::from_millis(25));
    assert!(!db.is_ready(), "shutdown must immediately mark unready");

    release_tx.send(()).unwrap();
    hold.join().unwrap();
    drained.join().unwrap();
    shutdown_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("writer.shutdown() timed out")
        .unwrap();
    shutdown_handle.join().unwrap();

    // Closing read pools before the writable connection lets SQLite checkpoint and delete `-wal`.
    assert!(
        !wal_path.exists(),
        "expected `-wal` file to be checkpointed and removed on clean shutdown"
    );

    let ro = ReadOnlyDatabase::open(&path, 1).unwrap();
    let vals: Vec<String> = ro
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT val FROM log ORDER BY seq")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap();
    assert_eq!(vals, vec!["first", "drained"]);
    ro.close();
}

#[test]
fn readonly_pool_rejects_writes_and_health_ping_succeeds_while_readers_saturated() {
    let tmp = TempDir::new().unwrap();
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("ro-pool.db"), 4)
            .reader_max_connections(2)
            .lock_wait(Duration::from_millis(40))
            .health_wait(Duration::from_millis(200)),
        Arc::new(NoopObserver),
    );

    // Read-only connection rejects write attempts (`SQLITE_OPEN_READ_ONLY` + `query_only = ON`).
    let write_attempt = db.read(|conn| conn.execute("INSERT INTO log(val) VALUES ('nope')", []));
    assert!(matches!(write_attempt, Err(ReadError::Database(_))));

    // Saturate every connection in `readers`.
    let c1 = db.readers().get().unwrap();
    let c2 = db.readers().get().unwrap();
    assert!(matches!(
        db.readers().get_timeout(Duration::from_millis(25)),
        Err(ReadError::Timeout)
    ));

    // Dedicated health connection still answers `ping()` and `is_ready()` immediately!
    db.ping().unwrap();
    assert!(db.is_ready());

    // `stop_readiness` flips `is_ready()` to false without closing readers.
    db.stop_readiness();
    assert!(!db.is_ready());
    db.ping().unwrap();

    // Custom error `try_read` works once a reader connection is released.
    drop(c1);
    let custom: Result<i64, ReadError> =
        db.try_read(|conn| Ok(conn.query_row("SELECT count(*) FROM log", [], |r| r.get(0))?));
    assert_eq!(custom.unwrap(), 0);
    drop(c2);

    shutdown_bounded(writer).unwrap();
    assert!(matches!(db.readers().get(), Err(ReadError::Closed)));
    assert!(matches!(db.ping(), Err(ReadError::Closed)));
}

#[test]
fn read_only_database_reads_readiness_rejects_writes_and_closes() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("readonly.db");
    let (db, writer) = open_test_db(OpenOptions::new(&path, 4), Arc::new(NoopObserver));
    db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('hello')", [])?;
        Ok(())
    })
    .unwrap();
    shutdown_bounded(writer).unwrap();

    let ro = ReadOnlyDatabase::open(&path, 2).unwrap();
    assert!(ro.is_ready());
    ro.ping().unwrap();

    let val: String = ro
        .read(|conn| conn.query_row("SELECT val FROM log", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(val, "hello");

    let custom: Result<String, ReadError> =
        ro.try_read(|conn| Ok(conn.query_row("SELECT val FROM log", [], |r| r.get(0))?));
    assert_eq!(custom.unwrap(), "hello");

    // Enforced read-only rejects writes.
    let write_err = ro.read(|conn| conn.execute("INSERT INTO log(val) VALUES ('bad')", []));
    assert!(matches!(write_err, Err(ReadError::Database(_))));

    // Saturating readers does not block ping.
    let _c1 = ro.readers().get().unwrap();
    let _c2 = ro.readers().get().unwrap();
    ro.ping().unwrap();

    ro.stop_readiness();
    assert!(!ro.is_ready());

    // Closing wakes/rejects subsequent reads and health pings.
    ro.close();
    assert!(!ro.is_ready());
    assert!(matches!(ro.read(|_| Ok(())), Err(ReadError::Closed)));
    assert!(matches!(ro.ping(), Err(ReadError::Closed)));
}

#[test]
fn checkpoint_runs_all_modes_without_emitting_outcome_or_duration_metrics() {
    let tmp = TempDir::new().unwrap();
    let observer = Arc::new(RecordingObserver::default());
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("ckpt.db"), 4),
        observer.clone(),
    );

    db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('wal-row')", [])?;
        Ok(())
    })
    .unwrap();

    let outcomes_before = observer.outcomes().len();
    let durations_before = observer.durations.load(Ordering::SeqCst);

    for mode in [
        CheckpointMode::Passive,
        CheckpointMode::Full,
        CheckpointMode::Restart,
        CheckpointMode::Truncate,
    ] {
        let ckpt = db.checkpoint(mode).unwrap();
        assert_eq!(ckpt.busy, 0);
        assert!(ckpt.log_frames >= 0);
        assert!(ckpt.checkpointed_frames >= 0);
    }

    assert_eq!(observer.outcomes().len(), outcomes_before);
    assert_eq!(observer.durations.load(Ordering::SeqCst), durations_before);
    assert_eq!(observer.active_balance(), 0);

    shutdown_bounded(writer).unwrap();
}

#[test]
fn begin_immediate_sqlite_busy_keeps_writer_alive() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("busy.db");
    let observer = Arc::new(RecordingObserver::default());
    let (db, writer) = open_test_db(
        OpenOptions::new(&path, 4).lock_wait(Duration::from_millis(50)),
        observer.clone(),
    );

    // Hold a write lock from an external connection so `BEGIN IMMEDIATE` hits SQLITE_BUSY.
    let ext = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    ext.execute_batch("BEGIN IMMEDIATE; INSERT INTO log(val) VALUES ('external');")
        .unwrap();

    let busy_res = db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('blocked')", [])?;
        Ok(())
    });
    match busy_res {
        Err(WriteError::Database(ref err)) => {
            assert!(is_sqlite_busy(err), "expected SQLITE_BUSY, got {err}");
        }
        other => panic!("expected WriteError::Database(SQLITE_BUSY), got {other:?}"),
    }
    assert_eq!(observer.count(WriteOutcome::Failed), 1);
    assert!(
        !db.is_closed(),
        "SQLITE_BUSY on BEGIN IMMEDIATE must keep writer alive"
    );
    assert!(!writer.is_finished());

    // Release external write lock and verify the writer immediately handles subsequent writes.
    ext.execute_batch("COMMIT;").unwrap();
    drop(ext);

    db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('after-busy')", [])?;
        Ok(())
    })
    .unwrap();

    let vals: Vec<String> = db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT val FROM log ORDER BY seq")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap();
    assert_eq!(vals, vec!["external", "after-busy"]);
    assert_eq!(observer.count(WriteOutcome::Committed), 1);

    shutdown_bounded(writer).unwrap();
}

#[test]
fn write_async_works_with_pure_std_executor_and_reports_reply_lost_on_drop() {
    let tmp = TempDir::new().unwrap();
    let observer = Arc::new(RecordingObserver::default());
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("async.db"), 8),
        observer.clone(),
    );

    // Normal `write_async` polled via tiny std `block_on` (zero Tokio).
    let inserted: i64 = block_on(db.write_async::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('async-1')", [])?;
        Ok(tx.last_insert_rowid())
    }))
    .unwrap();
    assert_eq!(inserted, 1);

    // Block the writer so a second `write_async` future stays Pending on its first poll.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let db_hold = db.clone();
    let hold = thread::spawn(move || {
        db_hold
            .write::<_, WriteError, _>(move |tx, _| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                tx.execute("INSERT INTO log(val) VALUES ('hold')", [])?;
                Ok(())
            })
            .unwrap();
    });
    entered_rx.recv().unwrap();

    // Poll once to admit, confirm Pending, then drop the future before release.
    {
        let mut pending_fut = Box::pin(db.mutations().write_async::<_, WriteError, _>(|tx, _| {
            tx.execute(
                "INSERT INTO log(val) VALUES ('dropped-fut-still-commits')",
                [],
            )?;
            Ok(())
        }));
        let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(
            Pin::as_mut(&mut pending_fut).poll(&mut cx),
            Poll::Pending
        ));
        // Dropping `pending_fut` cancels only the caller's wait, NOT the admitted transaction.
    }

    release_tx.send(()).unwrap();
    hold.join().unwrap();
    shutdown_bounded(writer).unwrap();

    let ro = ReadOnlyDatabase::open(&tmp.path().join("async.db"), 1).unwrap();
    let vals: Vec<String> = ro
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT val FROM log ORDER BY seq")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap();
    assert_eq!(vals, vec!["async-1", "hold", "dropped-fut-still-commits"]);
    ro.close();

    assert_eq!(observer.count(WriteOutcome::Committed), 3);
    assert_eq!(observer.count(WriteOutcome::ReplyLost), 1);
    assert_eq!(observer.active_balance(), 0);
}

#[cfg(feature = "test-support")]
#[test]
fn test_support_seams_hold_fill_queue_fail_commit_clock_and_abort() {
    use std::{sync::atomic::AtomicBool, time::UNIX_EPOCH};

    let tmp = TempDir::new().unwrap();
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("seams.db"), 2),
        Arc::new(NoopObserver),
    );

    // 1. `clock().pin(...)`
    let pinned = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    assert_eq!(db.clock().pin(Some(pinned)), None);
    assert_eq!(db.now(), pinned);
    let seen_in_tx = db.write::<_, WriteError, _>(|_, now| Ok(now)).unwrap();
    assert_eq!(seen_in_tx, pinned);
    assert_eq!(db.clock().pin(None), Some(pinned));

    // 2. `fill_queue()`
    let full = db.fill_queue();
    let rejected = db.write::<_, WriteError, _>(|_, _| Ok(()));
    assert!(matches!(rejected, Err(WriteError::Unavailable)));
    assert!(!db.is_closed());
    drop(full);

    // 3. `fail_commit_after(1)`: next write commits, second write rolls back with injected error.
    db.fail_commit_after(1);
    db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('before-fault')", [])?;
        Ok(())
    })
    .unwrap();
    let injected = db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('rolled-back-by-fault')", [])?;
        Ok(())
    });
    assert!(matches!(
        injected,
        Err(WriteError::Database(rusqlite::Error::InvalidQuery))
    ));
    // Writer stays alive after injected rollback.
    db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('after-fault')", [])?;
        Ok(())
    })
    .unwrap();
    let vals: Vec<String> = db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT val FROM log ORDER BY seq")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap();
    assert_eq!(vals, vec!["before-fault", "after-fault"]);

    // 4. `hold()` blocks the writer until released.
    let (reached, release) = db.hold();
    reached.recv().unwrap();
    let db_after_hold = db.clone();
    let after_hold = thread::spawn(move || {
        db_after_hold.write::<_, WriteError, _>(|tx, _| {
            tx.execute("INSERT INTO log(val) VALUES ('after-hold')", [])?;
            Ok(())
        })
    });
    drop(release);
    after_hold.join().unwrap().unwrap();

    // 5. `abort_for_test()` cancels queued work with `OutcomeUnknown` and joins the writer thread.
    let (entered_tx, entered_rx) = mpsc::channel();
    let finished = Arc::new(AtomicBool::new(false));
    let finished_bg = Arc::clone(&finished);
    let db_inflight = db.clone();
    let inflight = thread::spawn(move || {
        db_inflight.write::<_, WriteError, _>(move |_, _| {
            entered_tx.send(()).unwrap();
            thread::sleep(Duration::from_millis(40));
            finished_bg.store(true, Ordering::Release);
            Ok(())
        })
    });
    entered_rx.recv().unwrap();

    let db_queued = db.clone();
    let queued = thread::spawn(move || db_queued.write::<_, WriteError, _>(|_, _| Ok(())));
    thread::sleep(Duration::from_millis(10));

    writer.abort_for_test();
    assert!(
        finished.load(Ordering::Acquire),
        "abort_for_test must join the writer thread before returning"
    );
    assert!(db.is_closed());
    assert!(!db.is_ready());
    assert!(matches!(
        queued.join().unwrap(),
        Err(WriteError::OutcomeUnknown)
    ));
    inflight.join().unwrap().unwrap();
    let after_abort = db.write::<_, WriteError, _>(|_, _| Ok(()));
    assert!(matches!(after_abort, Err(WriteError::Unavailable)));
}

#[test]
fn writer_panic_drops_ready_guard_and_reports_is_finished() {
    let tmp = TempDir::new().unwrap();
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("panic.db"), 4),
        Arc::new(NoopObserver),
    );
    assert!(db.is_ready());
    assert!(!writer.is_finished());

    let (tx, rx) = std::sync::mpsc::channel();
    let db_panic = db.clone();
    thread::spawn(move || {
        let _ =
            tx.send(db_panic.write::<(), WriteError, _>(|_, _| panic!("simulated writer panic")));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("panicking write did not wake caller");
    assert!(matches!(res, Err(WriteError::OutcomeUnknown)));

    let deadline = Instant::now() + Duration::from_secs(1);
    while !writer.is_finished() {
        assert!(
            Instant::now() < deadline,
            "writer did not finish after panic"
        );
        thread::sleep(Duration::from_millis(5));
    }
    // `writer` has not been dropped or shut down yet and `health` is still open, so `is_ready()`
    // becoming `false` specifically exercises `ReadyGuard::drop`.
    assert!(db.ping().is_ok());
    assert!(!db.is_ready());
    assert!(matches!(
        shutdown_bounded(writer),
        Err(ShutdownError::Panicked)
    ));
}

#[test]
fn dropping_all_database_handles_finishes_writer_and_reports_is_finished() {
    let tmp = TempDir::new().unwrap();
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("drop-db.db"), 4),
        Arc::new(NoopObserver),
    );
    assert!(!writer.is_finished());
    drop(db);

    let deadline = Instant::now() + Duration::from_secs(1);
    while !writer.is_finished() {
        assert!(
            Instant::now() < deadline,
            "writer did not finish after dropping all Database handles"
        );
        thread::sleep(Duration::from_millis(5));
    }
    shutdown_bounded(writer).unwrap();
}

#[test]
fn dropping_writer_immediately_clears_readiness() {
    let tmp = TempDir::new().unwrap();
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("drop-writer.db"), 4),
        Arc::new(NoopObserver),
    );

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let db_hold = db.clone();
    let hold = thread::spawn(move || {
        let _ = db_hold.write::<_, WriteError, _>(move |_, _| {
            entered_tx.send(()).unwrap();
            let _ = release_rx.recv();
            Ok(())
        });
    });
    entered_rx.recv().unwrap();

    // Writer thread is still blocked inside the transaction (`ReadyGuard` has not dropped yet).
    assert!(db.is_ready());
    drop(writer);
    assert!(
        !db.is_ready(),
        "dropping Writer must immediately clear readiness"
    );
    assert!(db.is_closed());

    let _ = release_tx.send(());
    hold.join().unwrap();
}

#[test]
fn read_pool_timeout_wakeup_and_close() {
    let tmp = TempDir::new().unwrap();
    let (db, writer) = open_test_db(
        OpenOptions::new(tmp.path().join("pool.db"), 4)
            .reader_max_connections(1)
            .lock_wait(Duration::from_millis(50)),
        Arc::new(NoopObserver),
    );

    let c1 = db.readers().get().unwrap();

    // Zero timeout fails immediately with `ReadError::Timeout`.
    assert!(matches!(
        db.readers().get_timeout(Duration::ZERO),
        Err(ReadError::Timeout)
    ));

    // Short non-zero timeout waits before failing with `ReadError::Timeout`.
    let start = Instant::now();
    assert!(matches!(
        db.readers().get_timeout(Duration::from_millis(30)),
        Err(ReadError::Timeout)
    ));
    assert!(start.elapsed() >= Duration::from_millis(20));

    // A blocked waiter wakes and succeeds when the held connection is returned.
    let pool_wake = db.readers().clone();
    let waiter = thread::spawn(move || {
        let conn = pool_wake.get_timeout(Duration::from_secs(2))?;
        let one: i64 = conn.query_row("SELECT 1", [], |r| r.get(0))?;
        Ok::<i64, ReadError>(one)
    });
    thread::sleep(Duration::from_millis(25));
    drop(c1);
    assert_eq!(waiter.join().unwrap().unwrap(), 1);

    // A blocked waiter wakes immediately with `ReadError::Closed` when `close()` is called.
    let c2 = db.readers().get().unwrap();
    let pool_close = db.readers().clone();
    let closed_waiter = thread::spawn(move || pool_close.get_timeout(Duration::from_secs(2)));
    thread::sleep(Duration::from_millis(25));
    db.readers().close();
    assert!(matches!(
        closed_waiter.join().unwrap(),
        Err(ReadError::Closed)
    ));
    drop(c2);

    shutdown_bounded(writer).unwrap();
}

#[test]
fn debug_display_and_error_source_coverage() {
    // `WriteError` variants
    let we_unavail = WriteError::from(QueueError::Unavailable);
    assert!(we_unavail.to_string().contains("unavailable"));
    assert!(we_unavail.source().is_none());
    assert!(!format!("{we_unavail:?}").is_empty());

    let we_unknown = WriteError::from(QueueError::OutcomeUnknown);
    assert!(we_unknown.to_string().contains("unknown"));
    assert!(we_unknown.source().is_none());

    let we_db = WriteError::from(rusqlite::Error::InvalidQuery);
    assert!(we_db.to_string().contains("database error"));
    assert!(we_db.source().is_some());

    let we_inv = WriteError::Invariant("broken invariant");
    assert!(we_inv.to_string().contains("broken invariant"));
    assert!(we_inv.source().is_none());

    // `ReadError` variants
    let re_closed = ReadError::Closed;
    assert!(re_closed.to_string().contains("closed"));
    assert!(re_closed.source().is_none());
    assert!(!format!("{re_closed:?}").is_empty());

    let re_timeout = ReadError::Timeout;
    assert!(re_timeout.to_string().contains("timed out"));
    assert!(re_timeout.source().is_none());

    let re_db = ReadError::from(rusqlite::Error::InvalidQuery);
    assert!(re_db.to_string().contains("database error"));
    assert!(re_db.source().is_some());

    // `OpenError` variants
    let oe_opt = OpenError::InvalidOption("bad option");
    assert!(oe_opt.to_string().contains("bad option"));
    assert!(oe_opt.source().is_none());
    assert!(!format!("{oe_opt:?}").is_empty());

    let oe_io = OpenError::from(std::io::Error::other("disk full"));
    assert!(oe_io.to_string().contains("disk full"));
    assert!(oe_io.source().is_some());

    let oe_db = OpenError::from(rusqlite::Error::InvalidQuery);
    assert!(oe_db.to_string().contains("database error"));
    assert!(oe_db.source().is_some());

    let oe_mig = OpenError::Migrate("schema boom".into());
    assert!(oe_mig.to_string().contains("schema boom"));
    assert!(oe_mig.source().is_some());

    let oe_spawn = OpenError::from(SpawnError::InvalidCapacity);
    assert!(oe_spawn.to_string().contains("spawn"));
    assert!(oe_spawn.source().is_some());

    // `Debug` impls on handles and pool types
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("debug.db");
    let (db, writer) = open_test_db(OpenOptions::new(&path, 4), Arc::new(NoopObserver));
    assert!(format!("{db:?}").contains("Database"));
    assert!(format!("{:?}", db.mutations()).contains("MutationSender"));
    assert!(format!("{writer:?}").contains("Writer"));
    assert!(format!("{:?}", db.readers()).contains("ReadPool"));
    let conn = db.readers().get().unwrap();
    assert!(format!("{conn:?}").contains("ReadConnection"));
    drop(conn);
    shutdown_bounded(writer).unwrap();

    let ro = ReadOnlyDatabase::open(&path, 1).unwrap();
    assert!(format!("{ro:?}").contains("ReadOnlyDatabase"));
    ro.close();
}

#[test]
fn foreign_keys_are_enabled_on_writer_and_readers() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("fk.db");
    let (db, writer) = Database::open(
        OpenOptions::new(&path, 4),
        |conn| -> rusqlite::Result<()> {
            conn.execute_batch(
                "CREATE TABLE parents (
                    id INTEGER PRIMARY KEY
                );
                CREATE TABLE children (
                    id INTEGER PRIMARY KEY,
                    parent_id INTEGER NOT NULL REFERENCES parents(id)
                );",
            )
        },
        Arc::new(NoopObserver),
    )
    .unwrap();

    // Both writer and read-only connections must have `PRAGMA foreign_keys = ON`.
    let writer_fk: i64 = db
        .write::<_, WriteError, _>(|tx, _| {
            Ok(tx.query_row("PRAGMA foreign_keys", [], |row| row.get(0))?)
        })
        .unwrap();
    let reader_fk: i64 = db
        .read(|conn| conn.query_row("PRAGMA foreign_keys", [], |row| row.get(0)))
        .unwrap();
    assert_eq!(writer_fk, 1);
    assert_eq!(reader_fk, 1);

    // Violating a foreign key constraint must fail and roll back cleanly.
    let violation = db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO children(id, parent_id) VALUES (1, 999)", [])?;
        Ok(())
    });
    match violation {
        Err(WriteError::Database(rusqlite::Error::SqliteFailure(err, _))) => {
            assert_eq!(err.code, rusqlite::ErrorCode::ConstraintViolation);
        }
        other => panic!("expected foreign-key constraint violation, got {other:?}"),
    }

    // Valid parent + child insert succeeds.
    db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO parents(id) VALUES (1)", [])?;
        tx.execute("INSERT INTO children(id, parent_id) VALUES (10, 1)", [])?;
        Ok(())
    })
    .unwrap();

    let count: i64 = db
        .read(|conn| conn.query_row("SELECT count(*) FROM children", [], |row| row.get(0)))
        .unwrap();
    assert_eq!(count, 1);

    shutdown_bounded(writer).unwrap();

    // Standalone `ReadOnlyDatabase` connections also enable `PRAGMA foreign_keys = ON`.
    let ro = ReadOnlyDatabase::open(&path, 1).unwrap();
    let ro_fk: i64 = ro
        .read(|conn| conn.query_row("PRAGMA foreign_keys", [], |row| row.get(0)))
        .unwrap();
    assert_eq!(ro_fk, 1);
    ro.close();
}

#[test]
fn shutdown_drains_inflight_readers_before_closing_writer_and_removes_wal() {
    use std::sync::atomic::AtomicBool;

    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("drain-readers.db");
    let wal_path = tmp.path().join("drain-readers.db-wal");

    let (db, writer) = open_test_db(OpenOptions::new(&path, 4), Arc::new(NoopObserver));
    db.write::<_, WriteError, _>(|tx, _| {
        tx.execute("INSERT INTO log(val) VALUES ('before-drain')", [])?;
        Ok(())
    })
    .unwrap();

    // Hold a checked-out read connection on another thread for 100ms while `shutdown()` runs.
    let (checked_out_tx, checked_out_rx) = mpsc::channel();
    let reader_done = Arc::new(AtomicBool::new(false));
    let reader_done_bg = Arc::clone(&reader_done);
    let pool = db.readers().clone();
    let reader_thread = thread::spawn(move || {
        let conn = pool.get().unwrap();
        let count: i64 = conn
            .query_row("SELECT count(*) FROM log", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1);
        checked_out_tx.send(()).unwrap();
        thread::sleep(Duration::from_millis(100));
        reader_done_bg.store(true, Ordering::Release);
        drop(conn);
    });
    checked_out_rx.recv().unwrap();

    // Run `writer.shutdown()` on a thread with a bounded timeout so regressions fail fast.
    let (shutdown_tx, shutdown_rx) = mpsc::channel();
    let shutdown_thread = thread::spawn(move || {
        let res = writer.shutdown();
        let _ = shutdown_tx.send(res);
    });
    let shutdown_res = shutdown_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("writer.shutdown() must drain in-flight readers without hanging");
    shutdown_res.unwrap();
    assert!(
        reader_done.load(Ordering::Acquire),
        "writer.shutdown() must wait for checked-out ReadConnections to finish before closing writer"
    );
    reader_thread.join().unwrap();
    shutdown_thread.join().unwrap();

    // Because `shutdown()` drained every reader before closing the writable connection, SQLite
    // checkpointed and removed the `-wal` file cleanly.
    assert!(
        !wal_path.exists(),
        "expected `-wal` file to be removed after draining in-flight readers on shutdown"
    );

    let ro = ReadOnlyDatabase::open(&path, 1).unwrap();
    let val: String = ro
        .read(|conn| conn.query_row("SELECT val FROM log", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(val, "before-drain");
    ro.close();
}

#[cfg(feature = "macros")]
mod macro_integration {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use rusqlite::{params, OptionalExtension};
    use sole_writer::rusqlite::MutationSender;

    // --- Pure SQL stores (ZERO sole-writer imports!) ---

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Item {
        id: i64,
        label: String,
        priority: i64,
        notes: Option<String>,
        created_at: i64,
    }

    #[derive(Debug, Clone)]
    struct NewItem {
        idempotency_key: String,
        label: String,
        priority: i64,
        notes: Option<String>,
    }

    #[derive(Clone, Default)]
    struct ItemStore;

    #[derive(Clone, Default)]
    struct AuditStore;

    #[derive(Debug)]
    enum ItemError {
        NotFound,
        Duplicate,
        Sqlite(rusqlite::Error),
    }

    impl fmt::Display for ItemError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Self::NotFound => f.write_str("item not found"),
                Self::Duplicate => f.write_str("item already exists"),
                Self::Sqlite(err) => write!(f, "{err}"),
            }
        }
    }

    impl std::error::Error for ItemError {}

    impl From<rusqlite::Error> for ItemError {
        fn from(err: rusqlite::Error) -> Self {
            Self::Sqlite(err)
        }
    }

    fn unix_secs(now: SystemTime) -> i64 {
        now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
    }

    impl ItemStore {
        fn list(&self, conn: &Connection) -> rusqlite::Result<Vec<Item>> {
            let mut stmt = conn
                .prepare("SELECT id, label, priority, notes, created_at FROM items ORDER BY id")?;
            let rows = stmt.query_map([], |row| {
                Ok(Item {
                    id: row.get(0)?,
                    label: row.get(1)?,
                    priority: row.get(2)?,
                    notes: row.get(3)?,
                    created_at: row.get(4)?,
                })
            })?;
            rows.collect()
        }

        fn create(
            &self,
            conn: &Connection,
            item: &NewItem,
            now: SystemTime,
        ) -> Result<Item, ItemError> {
            if let Some(existing) = conn
                .query_row(
                    "SELECT id, label, priority, notes, created_at \
                     FROM items WHERE idempotency_key = ?1",
                    [&item.idempotency_key],
                    |row| {
                        Ok(Item {
                            id: row.get(0)?,
                            label: row.get(1)?,
                            priority: row.get(2)?,
                            notes: row.get(3)?,
                            created_at: row.get(4)?,
                        })
                    },
                )
                .optional()?
            {
                return Ok(existing);
            }
            let taken: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM items WHERE label = ?1)",
                [&item.label],
                |row| row.get(0),
            )?;
            if taken {
                return Err(ItemError::Duplicate);
            }
            conn.query_row(
                "INSERT INTO items(idempotency_key, label, priority, notes, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5) \
                 RETURNING id, label, priority, notes, created_at",
                params![
                    item.idempotency_key,
                    item.label,
                    item.priority,
                    item.notes,
                    unix_secs(now),
                ],
                |row| {
                    Ok(Item {
                        id: row.get(0)?,
                        label: row.get(1)?,
                        priority: row.get(2)?,
                        notes: row.get(3)?,
                        created_at: row.get(4)?,
                    })
                },
            )
            .map_err(Into::into)
        }

        fn rename(&self, conn: &Connection, id: i64, label: &str) -> Result<(), ItemError> {
            let updated = conn.execute(
                "UPDATE items SET label = ?1 WHERE id = ?2",
                params![label, id],
            )?;
            if updated == 0 {
                return Err(ItemError::NotFound);
            }
            Ok(())
        }
    }

    impl AuditStore {
        fn record(
            &self,
            conn: &Connection,
            item_id: i64,
            action: &str,
            now: SystemTime,
        ) -> rusqlite::Result<()> {
            conn.execute(
                "INSERT INTO audit(item_id, action, at) VALUES (?1, ?2, ?3)",
                params![item_id, action, unix_secs(now)],
            )?;
            Ok(())
        }

        fn count(&self, conn: &Connection) -> rusqlite::Result<i64> {
            conn.query_row("SELECT count(*) FROM audit", [], |row| row.get(0))
        }
    }

    // --- Application DB wiring ---

    #[derive(Debug)]
    enum DbError {
        Item(ItemError),
        Sqlite(rusqlite::Error),
        Write(WriteError),
    }

    impl fmt::Display for DbError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Self::Item(err) => write!(f, "{err}"),
                Self::Sqlite(err) => write!(f, "{err}"),
                Self::Write(err) => write!(f, "{err}"),
            }
        }
    }

    impl std::error::Error for DbError {}

    impl From<ItemError> for DbError {
        fn from(err: ItemError) -> Self {
            Self::Item(err)
        }
    }

    impl From<rusqlite::Error> for DbError {
        fn from(err: rusqlite::Error) -> Self {
            Self::Sqlite(err)
        }
    }

    impl From<WriteError> for DbError {
        fn from(err: WriteError) -> Self {
            Self::Write(err)
        }
    }

    #[derive(Clone)]
    struct AppDb {
        db: Database,
        items: ItemStore,
        audit: AuditStore,
    }

    impl AppDb {
        fn new(db: Database, items: ItemStore, audit: AuditStore) -> Self {
            Self { db, items, audit }
        }

        fn list_items(&self) -> Result<Vec<Item>, ReadError> {
            self.db.read(|conn| self.items.list(conn))
        }

        #[sole_writer::write(conn, now)]
        fn create_item(&self, item: NewItem) -> Result<Item, DbError> {
            self.items.create(conn, &item, now)
        }

        #[sole_writer::write(conn)]
        fn rename_item(&self, id: i64, label: String) -> Result<(), DbError> {
            self.items.rename(conn, id, &label)
        }

        #[sole_writer::write(conn, now)]
        fn create_and_audit(&self, item: NewItem) -> Result<Item, DbError> {
            let created = self.items.create(conn, &item, now)?;
            self.audit.record(conn, created.id, "created", now)?;
            Ok(created)
        }

        #[sole_writer::write(conn, now)]
        fn create_then_fail(&self, item: NewItem) -> Result<Item, DbError> {
            let created = self.items.create(conn, &item, now)?;
            self.audit.record(conn, created.id, "pending", now)?;
            Err(DbError::Item(ItemError::NotFound))
        }

        /// Also confirms `conn` is `&mut rusqlite::Transaction<'_>` so nested savepoints work.
        #[sole_writer::write(conn, now)]
        fn create_with_rolled_back_savepoint(&self, item: NewItem) -> Result<Item, DbError> {
            let created = self.items.create(conn, &item, now)?;
            {
                let mut sp = conn.savepoint()?;
                self.audit.record(&sp, created.id, "tentative", now)?;
                sp.rollback()?;
            }
            self.audit.record(conn, created.id, "finalized", now)?;
            Ok(created)
        }
    }

    struct CustomFieldDb {
        writer: MutationSender,
        items: ItemStore,
    }

    impl CustomFieldDb {
        #[sole_writer::write(db = self.writer, conn, now)]
        fn create(&self, item: NewItem) -> Result<Item, DbError> {
            self.items.create(conn, &item, now)
        }
    }

    #[sole_writer::write(db = db, conn)]
    fn rename_free(db: &Database, items: ItemStore, id: i64, label: String) -> Result<(), DbError> {
        items.rename(conn, id, &label)
    }

    fn setup() -> (TempDir, Database, Writer) {
        let tmp = TempDir::new().unwrap();
        let (db, writer) = Database::open(
            OpenOptions::new(tmp.path().join("macro.db"), 4),
            |conn| -> rusqlite::Result<()> {
                conn.execute_batch(
                    "CREATE TABLE items (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        idempotency_key TEXT NOT NULL UNIQUE,
                        label TEXT NOT NULL UNIQUE,
                        priority INTEGER NOT NULL,
                        notes TEXT,
                        created_at INTEGER NOT NULL
                    );
                    CREATE TABLE audit (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        item_id INTEGER NOT NULL,
                        action TEXT NOT NULL,
                        at INTEGER NOT NULL
                    );",
                )
            },
            Arc::new(NoopObserver),
        )
        .unwrap();
        (tmp, db, writer)
    }

    #[test]
    fn attribute_macro_handles_objects_single_fields_savepoints_and_rollback() {
        let (_tmp, db, writer) = setup();
        let app = AppDb::new(db.clone(), ItemStore, AuditStore);

        let first = NewItem {
            idempotency_key: "req-1".into(),
            label: "hull-1".into(),
            priority: 1,
            notes: Some("drydock".into()),
        };
        let created = app.create_item(first.clone()).unwrap();
        assert_eq!(created.label, "hull-1");
        assert_eq!(created.priority, 1);

        // Idempotent retry returns the exact same item.
        let retried = app.create_item(first).unwrap();
        assert_eq!(retried, created);

        // Duplicate label returns ItemError::Duplicate.
        let dup = app.create_item(NewItem {
            idempotency_key: "req-2".into(),
            label: "hull-1".into(),
            priority: 2,
            notes: None,
        });
        assert!(matches!(dup, Err(DbError::Item(ItemError::Duplicate))));

        // Single-field rename via `#[sole_writer::write(conn)]`.
        app.rename_item(created.id, "hull-1a".into()).unwrap();

        // Multi-store atomic commit.
        let second = app
            .create_and_audit(NewItem {
                idempotency_key: "req-3".into(),
                label: "hull-2".into(),
                priority: 2,
                notes: None,
            })
            .unwrap();
        assert_eq!(db.read(|c| app.audit.count(c)).unwrap(), 1);

        // Multi-store failure rolls back BOTH items and audit rows.
        let rolled_back = app.create_then_fail(NewItem {
            idempotency_key: "req-4".into(),
            label: "hull-3".into(),
            priority: 3,
            notes: None,
        });
        assert!(matches!(
            rolled_back,
            Err(DbError::Item(ItemError::NotFound))
        ));
        assert_eq!(app.list_items().unwrap().len(), 2);
        assert_eq!(db.read(|c| app.audit.count(c)).unwrap(), 1);

        // Nested savepoint rollback leaves only the finalized audit entry.
        let sp_item = app
            .create_with_rolled_back_savepoint(NewItem {
                idempotency_key: "req-sp".into(),
                label: "hull-sp".into(),
                priority: 4,
                notes: None,
            })
            .unwrap();
        assert_eq!(db.read(|c| app.audit.count(c)).unwrap(), 2);

        // Custom `db = self.writer` (`MutationSender`) and free sync fn `db = db` both work.
        let custom = CustomFieldDb {
            writer: db.mutations().clone(),
            items: ItemStore,
        };
        let third = custom
            .create(NewItem {
                idempotency_key: "req-5".into(),
                label: "hull-3".into(),
                priority: 3,
                notes: None,
            })
            .unwrap();
        rename_free(&db, ItemStore, second.id, "hull-2a".into()).unwrap();

        let all = app.list_items().unwrap();
        assert_eq!(all.len(), 4);
        assert_eq!(all[0].label, "hull-1a");
        assert_eq!(all[1].label, "hull-2a");
        assert_eq!(all[2].id, sp_item.id);
        assert_eq!(all[3].id, third.id);

        shutdown_bounded(writer).unwrap();
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn attribute_macro_respects_pinned_clock_and_full_queue_backpressure() {
        let (_tmp, db, writer) = setup();
        let pinned = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        db.clock().pin(Some(pinned));

        let app = AppDb::new(db.clone(), ItemStore, AuditStore);
        let created = app
            .create_item(NewItem {
                idempotency_key: "clock-1".into(),
                label: "clocked".into(),
                priority: 1,
                notes: None,
            })
            .unwrap();
        assert_eq!(created.created_at, 1_800_000_000);

        let full = db.fill_queue();
        let rejected = app.rename_item(created.id, "blocked".into());
        assert!(matches!(
            rejected,
            Err(DbError::Write(WriteError::Unavailable))
        ));
        drop(full);

        shutdown_bounded(writer).unwrap();
    }
}
