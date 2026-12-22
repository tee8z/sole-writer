//! Integration tests for `sole_writer::rusqlite::durable` (built on `crate::durable::generic`).
#![cfg(all(feature = "rusqlite", feature = "durable"))]

use std::{
    error::Error as StdError,
    sync::{
        atomic::{AtomicU32, AtomicUsize, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant, SystemTime},
};

use rusqlite::{Connection, OpenFlags};
use sole_writer::{
    durable::generic::DurableOpenError,
    rusqlite::{
        durable::{
            ensure_rollback_safe, DurableError, MessageCodec, Operation, Outcome, Receipt, State,
            SubmitError, MAX_PAYLOAD, RECEIPTS_TABLE_SQL,
        },
        Database, OpenError, ShutdownError, WriteError, Writer,
    },
    NoopObserver, OpenOptions,
};
use tempfile::TempDir;
use uuid::Uuid;

struct DemoCommands {
    queue: &'static str,
    flaky_attempts: Arc<AtomicU32>,
    apply_calls: Arc<AtomicUsize>,
}

impl DemoCommands {
    fn new(queue: &'static str) -> Self {
        Self {
            queue,
            flaky_attempts: Arc::new(AtomicU32::new(0)),
            apply_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

enum DemoOp {
    Insert {
        msg: String,
        apply_calls: Arc<AtomicUsize>,
    },
    RejectDomain(&'static str),
    FailAlways {
        apply_calls: Arc<AtomicUsize>,
    },
    FailThenSucceed {
        fail_times: u32,
        counter: Arc<AtomicU32>,
        msg: String,
    },
}

impl MessageCodec for DemoCommands {
    fn queue(&self) -> &'static str {
        self.queue
    }

    fn decode(
        &self,
        payload: &[u8],
    ) -> Result<Box<dyn Operation>, Box<dyn std::error::Error + Send + Sync + 'static>> {
        let text = std::str::from_utf8(payload)?;
        if text == "FAIL_ALWAYS" {
            return Ok(Box::new(DemoOp::FailAlways {
                apply_calls: Arc::clone(&self.apply_calls),
            }));
        }
        if text == "REJECT_DOMAIN" {
            return Ok(Box::new(DemoOp::RejectDomain("domain_denied")));
        }
        if let Some(rest) = text.strip_prefix("FLAKY:") {
            let (n, msg) = rest
                .split_once(':')
                .ok_or_else(|| "expected FLAKY:<n>:<msg>".to_owned())?;
            return Ok(Box::new(DemoOp::FailThenSucceed {
                fail_times: n.parse()?,
                counter: Arc::clone(&self.flaky_attempts),
                msg: msg.to_owned(),
            }));
        }
        if let Some(msg) = text.strip_prefix("MSG:") {
            return Ok(Box::new(DemoOp::Insert {
                msg: msg.to_owned(),
                apply_calls: Arc::clone(&self.apply_calls),
            }));
        }
        Err("unsupported demo command".into())
    }
}

impl Operation for DemoOp {
    fn apply(
        &self,
        conn: &mut rusqlite::Transaction<'_>,
        _now: SystemTime,
    ) -> Result<Outcome, WriteError> {
        match self {
            Self::Insert { msg, apply_calls } => {
                apply_calls.fetch_add(1, Ordering::SeqCst);
                conn.execute("INSERT INTO log(msg) VALUES (?1)", [msg.as_str()])?;
                Ok(Outcome::Succeeded)
            }
            Self::RejectDomain(code) => Ok(Outcome::Rejected(code)),
            Self::FailAlways { apply_calls } => {
                apply_calls.fetch_add(1, Ordering::SeqCst);
                conn.execute("INSERT INTO log(msg) VALUES ('rolled-back')", [])?;
                Err(WriteError::Invariant("always fails"))
            }
            Self::FailThenSucceed {
                fail_times,
                counter,
                msg,
            } => {
                let attempt = counter.fetch_add(1, Ordering::SeqCst);
                if attempt < *fail_times {
                    conn.execute("INSERT INTO log(msg) VALUES ('flaky-rollback')", [])?;
                    return Err(WriteError::Invariant("transient attempt failure"));
                }
                conn.execute("INSERT INTO log(msg) VALUES (?1)", [msg.as_str()])?;
                Ok(Outcome::Succeeded)
            }
        }
    }
}

fn migrate_demo(conn: &mut Connection) -> rusqlite::Result<()> {
    conn.execute_batch(RECEIPTS_TABLE_SQL)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            msg TEXT NOT NULL
        );",
    )
}

fn shutdown_bounded(writer: Writer) -> Result<(), ShutdownError> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(writer.shutdown());
    });
    rx.recv_timeout(Duration::from_secs(3))
        .expect("writer.shutdown() timed out")
}

fn wait_for_final_status(db: &Database, id: Uuid) -> Receipt {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(receipt) = db.mutations().durable().status(id).unwrap() {
            if receipt.state != State::Queued {
                return receipt;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for receipt {id}"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn submit_status_idempotency_conflict_validation_and_clean_shutdown() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("durable.db");
    let wal_path = tmp.path().join("durable.db-wal");

    let commands = Arc::new(DemoCommands::new("demo"));
    let apply_calls = Arc::clone(&commands.apply_calls);
    let (db, writer) = Database::open_durable(
        OpenOptions::new(&path, 8),
        migrate_demo,
        Arc::new(NoopObserver),
        commands,
    )
    .unwrap();

    assert!(db.mutations().try_durable().is_some());
    let producer = db.mutations().durable();

    // Validation errors: nil UUID, oversized payload, undecodable payload.
    assert!(matches!(
        producer.submit(Uuid::nil(), b"MSG:hi".to_vec()),
        Err(SubmitError::Invalid)
    ));
    assert!(matches!(
        producer.submit(Uuid::new_v4(), vec![b'x'; MAX_PAYLOAD + 1]),
        Err(SubmitError::Invalid)
    ));
    assert!(matches!(
        producer.submit(Uuid::new_v4(), b"BOGUS".to_vec()),
        Err(SubmitError::Invalid)
    ));

    // Unknown ID reports None.
    assert_eq!(producer.status(Uuid::new_v4()).unwrap(), None);

    // Valid submit succeeds and commits receipt.
    let id = Uuid::new_v4();
    let first = producer.submit(id, b"MSG:alpha".to_vec()).unwrap();
    assert_eq!(first.operation_id, id);
    let final_receipt = wait_for_final_status(&db, id);
    assert_eq!(final_receipt.state, State::Succeeded);
    assert_eq!(final_receipt.error_code, None);

    // Idempotent retry with identical payload returns existing Succeeded receipt without re-applying.
    let retry = producer.submit(id, b"MSG:alpha".to_vec()).unwrap();
    assert_eq!(retry, final_receipt);
    assert_eq!(apply_calls.load(Ordering::SeqCst), 1);

    // Same ID with different payload fails with Conflict (409).
    let conflict = producer.submit(id, b"MSG:different".to_vec());
    assert!(matches!(conflict, Err(SubmitError::Conflict)));

    // Domain rejection returns Rejected receipt with error code.
    let rej_id = Uuid::new_v4();
    producer.submit(rej_id, b"REJECT_DOMAIN".to_vec()).unwrap();
    let rej_receipt = wait_for_final_status(&db, rej_id);
    assert_eq!(rej_receipt.state, State::Rejected);
    assert_eq!(rej_receipt.error_code.as_deref(), Some("domain_denied"));

    shutdown_bounded(writer).unwrap();

    // Clean shutdown removed SQLite `-wal` and compacted durable journal to 0 bytes.
    assert!(!wal_path.exists());
    ensure_rollback_safe(&path).unwrap();
}

#[test]
fn try_durable_none_and_durable_panics_when_opened_without_durable() {
    let tmp = TempDir::new().unwrap();
    let (db, writer) = Database::open(
        OpenOptions::new(tmp.path().join("plain.db"), 4),
        migrate_demo,
        Arc::new(NoopObserver),
    )
    .unwrap();
    assert!(db.mutations().try_durable().is_none());
    let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = db.mutations().durable();
    }));
    assert!(panic_res.is_err());
    shutdown_bounded(writer).unwrap();
}

#[test]
fn shared_capacity_with_ordinary_writes_returns_full() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("shared-cap.db");
    let (db, writer) = Database::open_durable(
        OpenOptions::new(&path, 1).queue_wait(Duration::from_secs(5)),
        migrate_demo,
        Arc::new(NoopObserver),
        Arc::new(DemoCommands::new("cap")),
    )
    .unwrap();

    // Block the writer inside an ordinary `db.write`.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let db_hold = db.clone();
    let hold = thread::spawn(move || {
        db_hold
            .write::<_, WriteError, _>(move |tx, _| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                tx.execute("INSERT INTO log(msg) VALUES ('ordinary')", [])?;
                Ok(())
            })
            .unwrap();
    });
    entered_rx.recv().unwrap();

    // Occupy the single remaining queue slot with a durable submit (returns Queued immediately).
    let id1 = Uuid::new_v4();
    let r1 = db
        .mutations()
        .durable()
        .submit(id1, b"MSG:first".to_vec())
        .unwrap();
    assert_eq!(r1.state, State::Queued);

    // While the single slot is occupied, both a second durable submit AND an ordinary write hit backpressure.
    assert!(matches!(
        db.mutations()
            .durable()
            .submit(Uuid::new_v4(), b"MSG:second".to_vec()),
        Err(SubmitError::Full)
    ));
    assert!(matches!(
        db.write::<_, WriteError, _>(|_, _| Ok(())),
        Err(WriteError::Unavailable)
    ));

    // While pending in journal, `ensure_rollback_safe` must refuse rollback!
    assert!(ensure_rollback_safe(&path).is_err());

    // Release hold and verify both the ordinary write and durable write commit in order.
    release_tx.send(()).unwrap();
    hold.join().unwrap();
    let final_r1 = wait_for_final_status(&db, id1);
    assert_eq!(final_r1.state, State::Succeeded);

    shutdown_bounded(writer).unwrap();
    ensure_rollback_safe(&path).unwrap();
}

#[test]
fn retry_three_attempts_then_reject_failed_and_flaky_succeeds() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("retry.db");
    let commands = Arc::new(DemoCommands::new("retry"));
    let apply_calls = Arc::clone(&commands.apply_calls);
    let (db, writer) = Database::open_durable(
        OpenOptions::new(&path, 8),
        migrate_demo,
        Arc::new(NoopObserver),
        commands,
    )
    .unwrap();

    // Fails 2 times then succeeds on attempt 3.
    let flaky_id = Uuid::new_v4();
    db.mutations()
        .durable()
        .submit(flaky_id, b"FLAKY:2:recovered".to_vec())
        .unwrap();
    let flaky_receipt = wait_for_final_status(&db, flaky_id);
    assert_eq!(flaky_receipt.state, State::Succeeded);

    // Fails all 3 attempts -> rejected with `"failed"` and rolls back all partial writes.
    let fail_id = Uuid::new_v4();
    db.mutations()
        .durable()
        .submit(fail_id, b"FAIL_ALWAYS".to_vec())
        .unwrap();
    let fail_receipt = wait_for_final_status(&db, fail_id);
    assert_eq!(fail_receipt.state, State::Rejected);
    assert_eq!(fail_receipt.error_code.as_deref(), Some("failed"));
    assert_eq!(apply_calls.load(Ordering::SeqCst), 3);

    // Writer stays alive and only the committed flaky row exists in `log`.
    let msgs: Vec<String> = db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT msg FROM log ORDER BY id")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap();
    assert_eq!(msgs, vec!["recovered"]);

    shutdown_bounded(writer).unwrap();
}

#[cfg(feature = "test-support")]
#[test]
fn crash_before_compaction_replays_once_without_double_applying_and_rejection_rollback_keeps_journal(
) {
    use sole_writer::rusqlite::durable::{journal_path, test_commands};

    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("crash.db");

    // 1. Crash while queued entry is uncompacted in journal (never applied before crash).
    let id_unapplied = Uuid::new_v4();
    {
        let (db, writer) = Database::open_durable(
            OpenOptions::new(&path, 4),
            |conn| -> rusqlite::Result<()> {
                migrate_demo(conn)?;
                conn.execute_batch(
                    "CREATE TABLE IF NOT EXISTS durable_test_applications(payload BLOB NOT NULL);",
                )
            },
            Arc::new(NoopObserver),
            test_commands(),
        )
        .unwrap();

        let (reached, _release) = db.hold();
        reached.recv().unwrap();

        // Submit while writer is held: journaled on disk, not yet applied in SQLite.
        let r = db
            .mutations()
            .durable()
            .submit(id_unapplied, b"payload-1".to_vec())
            .unwrap();
        assert_eq!(r.state, State::Queued);
        assert!(ensure_rollback_safe(&path).is_err());

        // Abort abruptly (simulating crash before apply & compaction).
        writer.abort_for_test();
    }

    // Reopen: recovery replays `id_unapplied` exactly once and compacts the journal.
    {
        let (db, writer) = Database::open_durable(
            OpenOptions::new(&path, 4),
            |_| Ok::<(), rusqlite::Error>(()),
            Arc::new(NoopObserver),
            test_commands(),
        )
        .unwrap();

        let receipt = wait_for_final_status(&db, id_unapplied);
        assert_eq!(receipt.state, State::Succeeded);

        let count: i64 = db
            .read(|c| {
                c.query_row("SELECT count(*) FROM durable_test_applications", [], |r| {
                    r.get(0)
                })
            })
            .unwrap();
        assert_eq!(count, 1);

        shutdown_bounded(writer).unwrap();
    }
    ensure_rollback_safe(&path).unwrap();

    // 2. Crash AFTER SQLite committed receipt + side effect, BEFORE journal compaction:
    // Save the raw journal bytes from a held submission, let it commit, overwrite the journal
    // back with those bytes, and reopen -> must NOT double-apply!
    let id_post_commit = Uuid::new_v4();
    let saved_wal: Vec<u8>;
    {
        let (db, writer) = Database::open_durable(
            OpenOptions::new(&path, 4),
            |_| Ok::<(), rusqlite::Error>(()),
            Arc::new(NoopObserver),
            test_commands(),
        )
        .unwrap();
        let (reached, release) = db.hold();
        reached.recv().unwrap();
        db.mutations()
            .durable()
            .submit(id_post_commit, b"payload-2".to_vec())
            .unwrap();
        saved_wal = std::fs::read(journal_path(&path, "test").unwrap()).unwrap();
        assert!(!saved_wal.is_empty());
        drop(release);
        let receipt = wait_for_final_status(&db, id_post_commit);
        assert_eq!(receipt.state, State::Succeeded);
        shutdown_bounded(writer).unwrap();
    }
    // Restore the pre-compaction journal bytes to simulate a crash right after SQLite COMMIT.
    std::fs::write(journal_path(&path, "test").unwrap(), &saved_wal).unwrap();
    assert!(ensure_rollback_safe(&path).is_err());

    {
        let (db, writer) = Database::open_durable(
            OpenOptions::new(&path, 4),
            |_| Ok::<(), rusqlite::Error>(()),
            Arc::new(NoopObserver),
            test_commands(),
        )
        .unwrap();
        let receipt = wait_for_final_status(&db, id_post_commit);
        assert_eq!(receipt.state, State::Succeeded);
        let count: i64 = db
            .read(|c| {
                c.query_row("SELECT count(*) FROM durable_test_applications", [], |r| {
                    r.get(0)
                })
            })
            .unwrap();
        assert_eq!(
            count, 2,
            "replaying committed journal entry must not double-apply"
        );
        shutdown_bounded(writer).unwrap();
    }
    ensure_rollback_safe(&path).unwrap();

    // 3. Rollback of the `"failed"` rejection receipt keeps the entry in the journal for next start.
    let id_rej_rb = Uuid::new_v4();
    {
        let (db, writer) = Database::open_durable(
            OpenOptions::new(&path, 4),
            |_| Ok::<(), rusqlite::Error>(()),
            Arc::new(NoopObserver),
            Arc::new(DemoCommands::new("rejrb")),
        )
        .unwrap();
        // Arm `fail_commit_after(0)` right before the 4th tx (3 apply failures + 1 rejection tx):
        // With `FAIL_ALWAYS`, `apply` itself returns `Err`, so `fail_commit` is decremented on each
        // apply (3 times -> skip=3 hits the 4th transaction, which is `reject`!).
        db.fail_commit_after(3);
        db.mutations()
            .durable()
            .submit(id_rej_rb, b"FAIL_ALWAYS".to_vec())
            .unwrap();
        // Wait for writer to process the command by running a follow-up barrier write.
        db.write::<_, WriteError, _>(|_, _| Ok(())).unwrap();
        // No receipt was committed because the rejection transaction rolled back!
        assert_eq!(
            db.read(|c| {
                c.query_row(
                    "SELECT count(*) FROM write_operation_receipts WHERE operation_id = ?1",
                    [id_rej_rb.to_string()],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap(),
            0
        );
        // Journal still contains the entry so the next start will replay/reject it.
        assert!(ensure_rollback_safe(&path).is_err());
        shutdown_bounded(writer).unwrap();
    }
    assert!(ensure_rollback_safe(&path).is_err());

    // Next restart replays it and commits the `"failed"` rejection receipt cleanly, compacting journal.
    {
        let (db, writer) = Database::open_durable(
            OpenOptions::new(&path, 4),
            |_| Ok::<(), rusqlite::Error>(()),
            Arc::new(NoopObserver),
            Arc::new(DemoCommands::new("rejrb")),
        )
        .unwrap();
        let receipt = wait_for_final_status(&db, id_rej_rb);
        assert_eq!(receipt.state, State::Rejected);
        assert_eq!(receipt.error_code.as_deref(), Some("failed"));
        shutdown_bounded(writer).unwrap();
    }
    ensure_rollback_safe(&path).unwrap();
}

#[test]
fn corrupt_receipt_fails_closed_and_durable_writer_lifecycle_checks() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("corrupt.db");
    let corrupt_state_id = Uuid::new_v4();
    let corrupt_type_id = Uuid::new_v4();

    // Create a receipt table WITHOUT `STRICT` / `CHECK` so we can inject both an invalid `state`
    // string and a wrong SQLite column type (`INTEGER` in `state`) to exercise both corruption
    // paths in `ReadPoolReceiptReader`.
    let (db, writer) = Database::open_durable(
        OpenOptions::new(&path, 4),
        |conn| -> rusqlite::Result<()> {
            conn.execute_batch(
                "CREATE TABLE write_operation_receipts (
                    operation_id TEXT PRIMARY KEY,
                    queue TEXT NOT NULL,
                    payload_hash BLOB NOT NULL,
                    state TEXT NOT NULL,
                    error_code TEXT,
                    completed_at TEXT NOT NULL
                );
                CREATE TABLE log (id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT NOT NULL);",
            )
        },
        Arc::new(NoopObserver),
        Arc::new(DemoCommands::new("corruptq")),
    )
    .unwrap();
    assert!(!writer.is_finished());

    let ext = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    ext.execute(
        "INSERT INTO write_operation_receipts \
         (operation_id, queue, payload_hash, state, error_code, completed_at) \
         VALUES (?1, 'corruptq', zeroblob(32), 'bogus_state', NULL, '2026-01-01T00:00:00Z')",
        [corrupt_state_id.to_string()],
    )
    .unwrap();
    ext.execute(
        "INSERT INTO write_operation_receipts \
         (operation_id, queue, payload_hash, state, error_code, completed_at) \
         VALUES (?1, 'corruptq', zeroblob(32), 12345, NULL, '2026-01-01T00:00:00Z')",
        [corrupt_type_id.to_string()],
    )
    .unwrap();
    drop(ext);

    // Both corrupt rows fail closed: `status` returns `Err(DurableError)`, `submit` refuses to
    // accept a duplicate under a corrupt ID (`SubmitError::Storage`), and admission closes so
    // further writes cannot proceed against corrupt durable state.
    for id in [corrupt_state_id, corrupt_type_id] {
        assert!(db.mutations().durable().status(id).is_err());
        assert!(matches!(
            db.mutations().durable().submit(id, b"MSG:nope".to_vec()),
            Err(SubmitError::Storage)
        ));
    }
    assert!(db.is_closed());
    assert!(matches!(
        db.write::<(), WriteError, _>(|_, _| Ok(())),
        Err(WriteError::Unavailable)
    ));
    assert!(matches!(
        db.mutations()
            .durable()
            .submit(Uuid::new_v4(), b"MSG:after-corrupt".to_vec()),
        Err(SubmitError::Storage)
    ));
    let _ = shutdown_bounded(writer);

    // Exercise durable `Writer::is_finished()` and `ShutdownError::Panicked` propagation on a
    // clean database.
    let path2 = tmp.path().join("panic.db");
    let (db2, writer2) = Database::open_durable(
        OpenOptions::new(&path2, 4),
        migrate_demo,
        Arc::new(NoopObserver),
        Arc::new(DemoCommands::new("panicq")),
    )
    .unwrap();
    assert!(!writer2.is_finished());
    let panic_res = db2.write::<(), WriteError, _>(|_, _| panic!("durable writer panic"));
    assert!(matches!(panic_res, Err(WriteError::OutcomeUnknown)));
    assert!(matches!(
        shutdown_bounded(writer2),
        Err(ShutdownError::Panicked)
    ));

    // `OpenError::Durable` Display and `Error::source()` coverage.
    let oe = OpenError::from(DurableOpenError::from(DurableError::from(
        std::io::Error::other("journal io"),
    )));
    assert!(oe.to_string().contains("durable queue error"));
    assert!(oe.source().is_some());
}

#[cfg(feature = "test-support")]
#[test]
fn apply_preexisting_receipt_idempotent_on_match_and_rejected_on_mismatch() {
    use sha2::{Digest, Sha256};

    let tmp = TempDir::new().unwrap();

    // Case A: receipt with matching payload hash already exists when `apply` runs -> returns Ok
    // without re-running `Operation::apply`, and journal compacts cleanly.
    let path_match = tmp.path().join("apply-match.db");
    let cmds_match = Arc::new(DemoCommands::new("matchq"));
    let calls_match = Arc::clone(&cmds_match.apply_calls);
    let (db_a, writer_a) = Database::open_durable(
        OpenOptions::new(&path_match, 4),
        migrate_demo,
        Arc::new(NoopObserver),
        cmds_match,
    )
    .unwrap();
    let (reached, release) = db_a.hold();
    reached.recv().unwrap();

    let id_match = Uuid::new_v4();
    let payload_match = b"MSG:already-committed".to_vec();
    db_a.mutations()
        .durable()
        .submit(id_match, payload_match.clone())
        .unwrap();

    let digest: [u8; 32] = Sha256::digest(&payload_match).into();
    let ext = Connection::open_with_flags(
        &path_match,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    ext.execute(
        "INSERT INTO write_operation_receipts \
         (operation_id, queue, payload_hash, state, error_code, completed_at) \
         VALUES (?1, 'matchq', ?2, 'succeeded', NULL, '2026-01-01T00:00:00Z')",
        rusqlite::params![id_match.to_string(), digest.as_slice()],
    )
    .unwrap();
    drop(ext);

    drop(release);
    db_a.write::<_, WriteError, _>(|_, _| Ok(())).unwrap();
    shutdown_bounded(writer_a).unwrap();
    assert_eq!(calls_match.load(Ordering::SeqCst), 0);
    ensure_rollback_safe(&path_match).unwrap();

    // Case B: receipt with mismatched payload hash already exists when `apply` runs -> rejects
    // with identity mismatch without calling `Operation::apply`, and journal stays uncompacted.
    let path_mismatch = tmp.path().join("apply-mismatch.db");
    let cmds_mismatch = Arc::new(DemoCommands::new("mismatchq"));
    let calls_mismatch = Arc::clone(&cmds_mismatch.apply_calls);
    let (db_b, writer_b) = Database::open_durable(
        OpenOptions::new(&path_mismatch, 4),
        migrate_demo,
        Arc::new(NoopObserver),
        cmds_mismatch,
    )
    .unwrap();
    let (reached, release) = db_b.hold();
    reached.recv().unwrap();

    let id_mismatch = Uuid::new_v4();
    db_b.mutations()
        .durable()
        .submit(id_mismatch, b"MSG:wrong-hash".to_vec())
        .unwrap();

    let wrong_digest = [0xABu8; 32];
    let ext = Connection::open_with_flags(
        &path_mismatch,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    ext.execute(
        "INSERT INTO write_operation_receipts \
         (operation_id, queue, payload_hash, state, error_code, completed_at) \
         VALUES (?1, 'mismatchq', ?2, 'succeeded', NULL, '2026-01-01T00:00:00Z')",
        rusqlite::params![id_mismatch.to_string(), wrong_digest.as_slice()],
    )
    .unwrap();
    drop(ext);

    drop(release);
    db_b.write::<_, WriteError, _>(|_, _| Ok(())).unwrap();
    shutdown_bounded(writer_b).unwrap();
    assert_eq!(calls_mismatch.load(Ordering::SeqCst), 0);
    assert!(
        ensure_rollback_safe(&path_mismatch).is_err(),
        "mismatched receipt in apply must not compact the journal"
    );
}

#[cfg(feature = "sqlx-sqlite")]
#[test]
fn cross_backend_compatibility_between_rusqlite_and_sqlx() {
    use sole_writer::durable as sqlx_durable;
    struct LogStore;
    impl sole_writer::rusqlite::SqliteStore for LogStore {
        type App = Database;
        type Error = rusqlite::Error;
        fn migrate(&self, conn: &mut Connection) -> rusqlite::Result<()> {
            migrate_demo(conn)
        }
        fn attach(self, db: Database) -> Database {
            db
        }
    }

    impl sole_writer::SqliteStore for LogStore {
        type App = sole_writer::Database;
        async fn migrate(&self, _: &mut sqlx::SqliteConnection) -> anyhow::Result<()> {
            Ok(())
        }
        fn attach(self, db: Self::App) -> Self::App {
            db
        }
    }

    struct SqlxLogCommands;
    struct SqlxLogOp(String);

    impl sqlx_durable::Operation for SqlxLogOp {
        fn apply<'a>(
            &'a self,
            conn: &'a mut sqlx::SqliteConnection,
            _now: time::OffsetDateTime,
        ) -> sqlx_durable::Replayed<'a> {
            Box::pin(async move {
                sqlx::query("INSERT INTO log(msg) VALUES (?)")
                    .bind(&self.0)
                    .execute(conn)
                    .await?;
                Ok(sqlx_durable::Outcome::Succeeded)
            })
        }
    }

    impl sqlx_durable::MessageCodec for SqlxLogCommands {
        fn queue(&self) -> &'static str {
            "xcompat"
        }

        fn decode(&self, payload: &[u8]) -> anyhow::Result<Box<dyn sqlx_durable::Operation>> {
            let text = std::str::from_utf8(payload)?;
            let msg = text
                .strip_prefix("MSG:")
                .ok_or_else(|| anyhow::anyhow!("bad prefix"))?;
            Ok(Box::new(SqlxLogOp(msg.to_owned())))
        }
    }

    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("xcompat.db");

    // Step 1: Write durable operation with `rusqlite`.
    let id_rusqlite = Uuid::new_v4();
    {
        let db = sole_writer::rusqlite::ManagedDatabase::new_durable(
            OpenOptions::new(&path, 8),
            LogStore,
            DemoCommands::new("xcompat"),
        )
        .unwrap();
        db.mutations()
            .durable()
            .submit(id_rusqlite, b"MSG:from-rusqlite".to_vec())
            .unwrap();
        let receipt = wait_for_final_status(&db, id_rusqlite);
        assert_eq!(receipt.state, State::Succeeded);
        db.shutdown().unwrap();
    }

    // Step 2: Reopen the EXACT same SQLite file & `.queues` directory with `sqlx-sqlite`!
    let id_sqlx = Uuid::new_v4();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let db = sole_writer::ManagedDatabase::new_durable(
            OpenOptions::new(&path, 8),
            LogStore,
            SqlxLogCommands,
        )
        .await
        .unwrap();

        // `sqlx` sees the exact `rusqlite` receipt, preserves idempotency, and detects conflicts!
        let seen = db
            .mutations()
            .durable()
            .status(id_rusqlite)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(seen.state, State::Succeeded);
        let replay = db
            .mutations()
            .durable()
            .submit(id_rusqlite, b"MSG:from-rusqlite".to_vec())
            .await
            .unwrap();
        assert_eq!(replay.state, State::Succeeded);
        assert!(matches!(
            db.mutations()
                .durable()
                .submit(id_rusqlite, b"MSG:conflict".to_vec())
                .await,
            Err(SubmitError::Conflict)
        ));

        // Submit a new operation via `sqlx`.
        db.mutations()
            .durable()
            .submit(id_sqlx, b"MSG:from-sqlx".to_vec())
            .await
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(r) = db.mutations().durable().status(id_sqlx).await.unwrap() {
                if r.state == State::Succeeded {
                    break;
                }
            }
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        db.shutdown().await.unwrap();
    });

    // Step 3: Reopen with `rusqlite` and verify it sees BOTH receipts and BOTH rows!
    {
        let (db, writer) = Database::open_durable(
            OpenOptions::new(&path, 8),
            |_| Ok::<(), rusqlite::Error>(()),
            Arc::new(NoopObserver),
            Arc::new(DemoCommands::new("xcompat")),
        )
        .unwrap();

        assert_eq!(
            db.mutations()
                .durable()
                .status(id_sqlx)
                .unwrap()
                .unwrap()
                .state,
            State::Succeeded
        );
        assert!(matches!(
            db.mutations()
                .durable()
                .submit(id_sqlx, b"MSG:wrong".to_vec()),
            Err(SubmitError::Conflict)
        ));

        let msgs: Vec<String> = db
            .read(|c| {
                let mut stmt = c.prepare("SELECT msg FROM log ORDER BY id")?;
                let rows = stmt.query_map([], |r| r.get(0))?;
                rows.collect()
            })
            .unwrap();
        assert_eq!(msgs, vec!["from-rusqlite", "from-sqlx"]);
        shutdown_bounded(writer).unwrap();
    }
}
