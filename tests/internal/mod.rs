//! The writer's lifecycle over this kernel's own command set: admission order, a full queue,
//! rollback, the queue-wait limit, an abandoned caller, shutdown, and read-only handles.

use std::{
    future::Future,
    path::Path,
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use futures::poll;
use tempfile::TempDir;
use tokio::{sync::oneshot, time::timeout};
use tokio_util::sync::CancellationToken;

use super::{
    Database, NoopObserver, OpenOptions, ReadOnlyDatabase, WriteError, WriteOutcome, Writer,
    WriterObserver,
};

#[derive(Default)]
struct TestObserver {
    active: AtomicI64,
    committed: AtomicU64,
    rolled_back: AtomicU64,
    failed: AtomicU64,
    rejected: AtomicU64,
    reply_lost: AtomicU64,
}

impl TestObserver {
    fn active(&self) -> i64 {
        self.active.load(Ordering::Acquire)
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
}

async fn open_db(path: &Path, capacity: usize) -> (Database, Writer, Arc<TestObserver>) {
    let observer = Arc::new(TestObserver::default());
    let (db, writer) = Database::open(
        OpenOptions::new(path, capacity),
        async |_conn| Ok(()),
        observer.clone(),
    )
    .await
    .unwrap();
    (db, writer, observer)
}

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(60), future)
        .await
        .expect("database lifecycle operation did not finish")
}

async fn close(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    bounded(writer.run(shutdown)).await.unwrap();
}

/// Statements in order in one writer transaction, as a typed command.
async fn transaction(db: &Database, statements: &[&'static str]) -> Result<u64, WriteError> {
    db.mutations().execute(statements.to_vec(), None).await
}

/// One statement in its own writer transaction.
async fn execute(db: &Database, statement: &'static str) -> Result<u64, WriteError> {
    transaction(db, &[statement]).await
}

async fn count(db: &Database, query: &'static str) -> i64 {
    bounded(sqlx::query_scalar(query).fetch_one(db.readers()))
        .await
        .unwrap()
}

#[tokio::test]
async fn shutdown_runs_every_write_accepted_before_it() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("drain.db");
    let (db, writer, obs) = open_db(&path, 16).await;
    // Hold the writer so the next write waits in the queue.
    let (running, release) = db.mutations().hold();
    bounded(running).await.unwrap();
    let mut queued = Box::pin(execute(
        &db,
        "CREATE TABLE drained (id INTEGER PRIMARY KEY)",
    ));
    // Polling reaches the reply wait: admission and enqueue have completed.
    assert!(poll!(&mut queued).is_pending());
    assert_eq!(obs.active(), 2);

    let shutdown = CancellationToken::new();
    let mut run = Box::pin(writer.run(shutdown.clone()));
    assert!(poll!(&mut run).is_pending());
    shutdown.cancel();
    // The writer is still busy with the hold, yet admission has closed.
    assert!(poll!(&mut run).is_pending());
    assert!(matches!(
        bounded(execute(&db, "SELECT 1")).await,
        Err(WriteError::Unavailable)
    ));
    assert!(poll!(&mut run).is_pending());
    release.send(()).unwrap();
    bounded(queued).await.unwrap();
    bounded(run).await.unwrap();

    let (db, writer, _) = open_db(&path, 16).await;
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'drained'"
        )
        .await,
        1,
        "the write queued before shutdown committed"
    );
    close(writer).await;
}

#[tokio::test]
async fn abort_before_shutdown_observation_stops_running_and_queued_writes() {
    for poll_writer in [false, true] {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("abort.db");
        let (db, writer, obs) = open_db(&path, 16).await;
        execute(&db, "CREATE TABLE abandoned (id INTEGER PRIMARY KEY)")
            .await
            .unwrap();

        // The running write has inserted inside its open transaction.
        let (started, running) = oneshot::channel();
        let (mut release, released) = oneshot::channel::<()>();
        let busy = tokio::spawn({
            let db = db.clone();
            async move {
                db.mutations()
                    .execute(
                        vec!["INSERT INTO abandoned VALUES (1)"],
                        Some((started, released)),
                    )
                    .await
            }
        });
        bounded(running).await.unwrap();
        let mut queued = Box::pin(execute(&db, "INSERT INTO abandoned VALUES (2)"));
        assert!(poll!(&mut queued).is_pending());
        assert_eq!(obs.active(), 2);

        let shutdown = CancellationToken::new();
        let mut run = Box::pin(writer.run(shutdown.clone()));
        if poll_writer {
            assert!(poll!(&mut run).is_pending());
        }
        // Keep run unpolled, or paused on shutdown, until its owner is aborted.
        let (held, holding) = oneshot::channel();
        let (_resume, resumed) = oneshot::channel::<()>();
        let supervisor = tokio::spawn(async move {
            held.send(()).unwrap();
            resumed.await.unwrap();
            run.await
        });
        bounded(holding).await.unwrap();
        shutdown.cancel();
        supervisor.abort();
        assert!(bounded(supervisor).await.unwrap_err().is_cancelled());
        bounded(release.closed()).await;
        assert!(matches!(
            bounded(busy).await.unwrap(),
            Err(WriteError::OutcomeUnknown)
        ));
        assert!(matches!(
            bounded(queued).await,
            Err(WriteError::OutcomeUnknown)
        ));
        assert!(!db.is_ready().await);
        assert!(matches!(
            bounded(execute(&db, "SELECT 1")).await,
            Err(WriteError::Unavailable)
        ));
        assert_eq!(
            count(&db, "SELECT count(*) FROM abandoned").await,
            0,
            "writer polled before abort: {poll_writer}"
        );
        bounded(db.readers().close()).await;
    }
}

#[tokio::test]
async fn readiness_answers_while_every_read_connection_is_busy() {
    let tmp = TempDir::new().unwrap();
    let (db, writer, _) = open_db(&tmp.path().join("ready.db"), 1).await;
    // Initialize the WAL database with a real write so shutdown must checkpoint and remove `-wal`.
    execute(&db, "CREATE TABLE ready_probe (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    assert!(tmp.path().join("ready.db-wal").exists());
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(bounded(db.readers().acquire()).await.unwrap());
    }
    // The read pool makes a fifth reader wait, up to 30 seconds, for a connection.
    assert!(timeout(Duration::from_millis(200), db.readers().acquire())
        .await
        .is_err());
    assert!(timeout(Duration::from_secs(5), db.is_ready())
        .await
        .expect("readiness waited behind the read pool"));
    drop(held);
    close(writer).await;
    assert!(!db.is_ready().await);
    assert!(
        !tmp.path().join("ready.db-wal").exists(),
        "every read connection closed before the writer's"
    );
}

#[tokio::test]
async fn opening_creates_the_missing_directories_above_the_database() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("state").join("shipyard").join("runs.db");
    let (db, writer, _) = open_db(&path, 1).await;
    assert!(path.is_file());
    execute(&db, "CREATE TABLE opened (id INTEGER)")
        .await
        .unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM opened").await, 0);
    close(writer).await;
}

#[tokio::test]
async fn writes_run_in_admission_order_and_a_full_queue_rejects_before_admission() {
    let tmp = TempDir::new().unwrap();
    let (db, writer, obs) = open_db(&tmp.path().join("order.db"), 2).await;
    let (running, release) = db.mutations().hold();
    bounded(running).await.unwrap();
    // The insert only succeeds if the table it needs was created first.
    let mut create = Box::pin(execute(&db, "CREATE TABLE ordered (id INTEGER)"));
    let mut insert = Box::pin(execute(&db, "INSERT INTO ordered VALUES (1)"));
    assert!(poll!(&mut create).is_pending());
    assert!(poll!(&mut insert).is_pending());
    // Two queued writes fill the queue; the running hold no longer occupies it.
    assert!(matches!(
        bounded(execute(&db, "INSERT INTO ordered VALUES (2)")).await,
        Err(WriteError::Unavailable)
    ));
    assert_eq!(obs.count(WriteOutcome::Rejected), 1);
    assert_eq!(obs.active(), 3);
    release.send(()).unwrap();
    bounded(create).await.unwrap();
    assert_eq!(bounded(insert).await.unwrap(), 1);
    assert_eq!(count(&db, "SELECT count(*) FROM ordered").await, 1);
    assert_eq!(obs.active(), 0);
    close(writer).await;
}

#[tokio::test]
async fn a_failed_apply_rolls_back_everything_it_did_and_the_writer_keeps_going() {
    let tmp = TempDir::new().unwrap();
    let (db, writer, obs) = open_db(&tmp.path().join("rollback.db"), 4).await;
    execute(&db, "CREATE TABLE kept (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    // The first statement succeeds inside the transaction; the second fails.
    assert!(matches!(
        transaction(
            &db,
            &[
                "INSERT INTO kept VALUES (1)",
                "INSERT INTO kept VALUES (2)",
                "INSERT INTO missing VALUES (1)",
            ]
        )
        .await,
        Err(WriteError::Database(_))
    ));
    assert_eq!(obs.count(WriteOutcome::RolledBack), 1);
    // Neither earlier insert was kept, and the next write still runs.
    assert_eq!(count(&db, "SELECT count(*) FROM kept").await, 0);
    assert_eq!(
        execute(&db, "INSERT INTO kept VALUES (1)").await.unwrap(),
        1
    );
    assert_eq!(obs.count(WriteOutcome::Committed), 2);
    close(writer).await;
}

#[tokio::test]
async fn an_injected_failure_rolls_back_a_successful_apply_once() {
    let tmp = TempDir::new().unwrap();
    let (db, writer, obs) = open_db(&tmp.path().join("injected.db"), 4).await;
    execute(&db, "CREATE TABLE kept (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    db.mutations().fail_commit_after(0).await;
    let failed = transaction(
        &db,
        &["INSERT INTO kept VALUES (1)", "INSERT INTO kept VALUES (2)"],
    )
    .await;
    assert!(
        matches!(&failed, Err(WriteError::Database(error)) if error.to_string().contains("injected failure before commit")),
        "{failed:?}"
    );
    assert_eq!(count(&db, "SELECT count(*) FROM kept").await, 0);
    assert_eq!(obs.count(WriteOutcome::RolledBack), 1);
    // The failure is consumed: the same writes commit when sent again.
    assert_eq!(
        transaction(
            &db,
            &["INSERT INTO kept VALUES (1)", "INSERT INTO kept VALUES (2)"]
        )
        .await
        .unwrap(),
        2
    );
    assert_eq!(count(&db, "SELECT count(*) FROM kept").await, 2);
    close(writer).await;
}

#[tokio::test]
async fn a_lost_reply_leaves_the_admitted_write_running_to_commit() {
    let tmp = TempDir::new().unwrap();
    let (db, writer, obs) = open_db(&tmp.path().join("lost.db"), 4).await;
    let (running, release) = db.mutations().hold();
    bounded(running).await.unwrap();
    let caller = tokio::spawn({
        let db = db.clone();
        async move { execute(&db, "CREATE TABLE committed (id INTEGER PRIMARY KEY)").await }
    });
    while obs.active() < 2 {
        tokio::task::yield_now().await;
    }
    caller.abort();
    assert!(bounded(caller).await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    // A later write is the completion barrier for the abandoned caller's write.
    execute(&db, "SELECT 1").await.unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'committed'"
        )
        .await,
        1
    );
    assert_eq!(obs.count(WriteOutcome::ReplyLost), 1);
    assert_eq!(obs.active(), 0);
    close(writer).await;
}

#[tokio::test]
async fn a_queue_wait_timeout_leaves_the_admitted_write_running_to_commit() {
    let tmp = TempDir::new().unwrap();
    let (db, writer, obs) = open_db(&tmp.path().join("queue-timeout.db"), 4).await;
    execute(&db, "CREATE TABLE committed (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    let (running, release) = db.mutations().hold();
    bounded(running).await.unwrap();
    let mut queued = Box::pin(execute(&db, "INSERT INTO committed VALUES (1)"));
    assert!(poll!(&mut queued).is_pending());
    assert_eq!(obs.active(), 2);

    // The writer is held before the timer advances, so disk speed does not decide the result.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(poll!(&mut queued).is_pending());
    // Allow one timer tick for deadline alignment, rather than another whole second.
    tokio::time::advance(Duration::from_millis(1001)).await;
    assert!(matches!(
        poll!(&mut queued),
        std::task::Poll::Ready(Err(WriteError::OutcomeUnknown))
    ));
    tokio::time::resume();
    assert_eq!(count(&db, "SELECT count(*) FROM committed").await, 0);
    assert_eq!(obs.active(), 2);

    release.send(()).unwrap();
    // The next command is a barrier: the timed-out command must still commit first.
    execute(&db, "SELECT 1").await.unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM committed").await, 1);
    assert_eq!(obs.count(WriteOutcome::ReplyLost), 1);
    assert_eq!(obs.active(), 0);
    close(writer).await;
}

#[tokio::test]
async fn the_two_second_queue_wait_limit_does_not_interrupt_a_running_transaction() {
    let tmp = TempDir::new().unwrap();
    let (db, writer, obs) = open_db(&tmp.path().join("timeout.db"), 4).await;
    execute(&db, "CREATE TABLE committed (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    let (started, running) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let mut caller = tokio::spawn({
        let db = db.clone();
        async move {
            db.mutations()
                .execute(
                    vec!["INSERT INTO committed VALUES (1)"],
                    Some((started, released)),
                )
                .await
        }
    });
    bounded(running).await.unwrap();
    // Pause only after SQLite has reached the held transaction, so disk I/O cannot
    // cause the runtime to advance its clock while setting up the test.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(poll!(&mut caller).is_pending());
    assert_eq!(obs.active(), 1);
    tokio::time::resume();
    release.send(()).unwrap();
    assert_eq!(bounded(caller).await.unwrap().unwrap(), 1);
    execute(&db, "SELECT 1").await.unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM committed").await, 1);
    assert_eq!(obs.count(WriteOutcome::ReplyLost), 0);
    assert_eq!(obs.active(), 0);
    close(writer).await;
}

#[tokio::test]
async fn read_only_database_reads_and_refuses_writes() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("readonly.db");
    let (db, writer) = Database::open(
        OpenOptions::new(&path, 2),
        async |conn| {
            sqlx::query("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
                .execute(&mut *conn)
                .await?;
            sqlx::query("INSERT INTO items VALUES (1, 'shipyard')")
                .execute(&mut *conn)
                .await?;
            Ok(())
        },
        Arc::new(NoopObserver),
    )
    .await
    .unwrap();
    close(writer).await;
    drop(db);

    let ro = ReadOnlyDatabase::open(&path, 2).await.unwrap();
    assert!(ro.is_ready().await);
    let label: String = sqlx::query_scalar("SELECT label FROM items WHERE id = 1")
        .fetch_one(ro.readers())
        .await
        .unwrap();
    assert_eq!(label, "shipyard");

    // Any write attempt fails closed under read_only(true) + PRAGMA query_only = ON.
    let write_err = sqlx::query("INSERT INTO items VALUES (2, 'blocked')")
        .execute(ro.readers())
        .await
        .unwrap_err();
    assert!(
        write_err.to_string().to_lowercase().contains("readonly"),
        "expected readonly error, got: {write_err}"
    );

    // Readiness uses its own connection while the read pool is saturated.
    let mut held = Vec::new();
    for _ in 0..2 {
        held.push(bounded(ro.readers().acquire()).await.unwrap());
    }
    assert!(timeout(Duration::from_millis(200), ro.readers().acquire())
        .await
        .is_err());
    assert!(timeout(Duration::from_secs(5), ro.is_ready())
        .await
        .expect("readiness waited behind saturated read pool"));
    drop(held);

    ro.close().await;
    assert!(!ro.is_ready().await);
}
