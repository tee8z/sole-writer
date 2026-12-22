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
        timeout(Duration::from_secs(5), release.closed())
            .await
            .expect("abandoned writer stopped running write promptly");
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

    // Skipping one commit lets the next write commit and rolls back the second.
    db.mutations().fail_commit_after(1).await;
    assert_eq!(
        execute(&db, "INSERT INTO kept VALUES (3)").await.unwrap(),
        1
    );
    let second_failed = execute(&db, "INSERT INTO kept VALUES (4)").await;
    assert!(
        matches!(&second_failed, Err(WriteError::Database(error)) if error.to_string().contains("injected failure before commit")),
        "{second_failed:?}"
    );
    assert_eq!(count(&db, "SELECT count(*) FROM kept").await, 3);
    assert_eq!(
        execute(&db, "INSERT INTO kept VALUES (4)").await.unwrap(),
        1
    );
    assert_eq!(count(&db, "SELECT count(*) FROM kept").await, 4);
    close(writer).await;
}

#[tokio::test]
async fn abort_for_test_waits_for_writer_task_cancellation_before_returning() {
    let tmp = TempDir::new().unwrap();
    let (db, writer, _) = open_db(&tmp.path().join("abort-sync.db"), 2).await;
    let (running, release) = db.mutations().hold();
    bounded(running).await.unwrap();
    // `abort_for_test` awaits the aborted writer task so its resources (including the held
    // oneshot receiver) are already dropped synchronously when the call returns.
    writer.abort_for_test().await;
    assert!(
        release.is_closed(),
        "writer task was still alive after abort_for_test returned"
    );
    #[cfg(feature = "durable")]
    {
        let (tx, _rx) = oneshot::channel();
        let cmd = crate::store::TestMutation::Execute {
            statements: vec![],
            hold: None,
            respond_to: tx,
        };
        assert_eq!(crate::WriteCommand::durable_operation(&cmd), None);
    }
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

    ro.stop_readiness();
    assert!(!ro.is_ready().await);
    // `ping` still answers while the health pool is open, even after readiness stops.
    ro.ping().await.unwrap();
    ro.close().await;
    assert!(!ro.is_ready().await);
    assert!(ro.ping().await.is_err());
}

#[tokio::test]
async fn open_options_write_outcome_decode_and_readiness_controls() {
    assert_eq!(WriteOutcome::Committed.as_str(), "committed");
    assert_eq!(WriteOutcome::RolledBack.as_str(), "rolled_back");
    assert_eq!(WriteOutcome::Failed.as_str(), "failed");
    assert_eq!(WriteOutcome::Rejected.as_str(), "rejected");
    assert_eq!(WriteOutcome::ReplyLost.as_str(), "reply_lost");

    assert_eq!(crate::decode::<u64>("42").unwrap(), 42);
    assert!(crate::decode::<u64>("not-a-number").is_err());

    let opts = OpenOptions::new("state.db", 8)
        .reader_max_connections(3)
        .lock_wait(Duration::from_secs(7))
        .health_wait(Duration::from_secs(4))
        .queue_wait(Duration::from_secs(9));
    assert_eq!(opts.reader_max_connections, 3);
    assert_eq!(opts.lock_wait, Duration::from_secs(7));
    assert_eq!(opts.health_wait, Duration::from_secs(4));
    assert_eq!(opts.queue_wait, Duration::from_secs(9));

    let tmp = TempDir::new().unwrap();
    let (db, writer, _) = open_db(&tmp.path().join("ready.db"), 2).await;
    #[cfg(feature = "durable")]
    assert!(db.mutations().try_durable().is_none());
    assert!(db.is_ready().await);
    db.stop_readiness();
    assert!(!db.is_ready().await);
    // Direct ping still succeeds while the database is open.
    db.ping().await.unwrap();
    close(writer).await;
    assert!(db.ping().await.is_err());
}

#[tokio::test]
async fn database_write_closure_runs_store_writes_with_rollback_and_clock() {
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Item {
        id: i64,
        label: String,
        priority: i64,
        notes: Option<String>,
        created_at: i64,
    }

    impl<'r> sqlx::FromRow<'r, sqlx::sqlite::SqliteRow> for Item {
        fn from_row(row: &'r sqlx::sqlite::SqliteRow) -> Result<Self, sqlx::Error> {
            use sqlx::Row;
            Ok(Self {
                id: row.try_get("id")?,
                label: row.try_get("label")?,
                priority: row.try_get("priority")?,
                notes: row.try_get("notes")?,
                created_at: row.try_get("created_at")?,
            })
        }
    }

    #[derive(Debug, Clone)]
    struct NewItem {
        label: String,
        priority: i64,
        notes: Option<String>,
    }

    #[derive(Clone, Default)]
    struct ItemStore;

    #[derive(Debug, thiserror::Error)]
    enum ItemError {
        #[error("not found")]
        NotFound,
        #[error("duplicate")]
        Duplicate,
        #[error(transparent)]
        Sqlx(#[from] sqlx::Error),
    }

    #[derive(Debug, thiserror::Error)]
    enum DbError {
        #[error(transparent)]
        Item(#[from] ItemError),
        #[error(transparent)]
        Write(#[from] WriteError),
    }

    impl ItemStore {
        async fn list(&self, pool: &sqlx::SqlitePool) -> Result<Vec<Item>, sqlx::Error> {
            sqlx::query_as("SELECT id, label, priority, notes, created_at FROM items ORDER BY id")
                .fetch_all(pool)
                .await
        }

        async fn create(
            &self,
            conn: &mut sqlx::SqliteConnection,
            item: &NewItem,
            now: time::OffsetDateTime,
        ) -> Result<Item, ItemError> {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM items WHERE label = ?)")
                    .bind(&item.label)
                    .fetch_one(&mut *conn)
                    .await?;
            if exists {
                return Err(ItemError::Duplicate);
            }
            sqlx::query_as(
                "INSERT INTO items(label, priority, notes, created_at) \
                 VALUES (?, ?, ?, ?) \
                 RETURNING id, label, priority, notes, created_at",
            )
            .bind(&item.label)
            .bind(item.priority)
            .bind(&item.notes)
            .bind(now.unix_timestamp())
            .fetch_one(&mut *conn)
            .await
            .map_err(Into::into)
        }

        async fn rename(
            &self,
            conn: &mut sqlx::SqliteConnection,
            id: i64,
            label: &str,
        ) -> Result<(), ItemError> {
            let updated = sqlx::query("UPDATE items SET label = ? WHERE id = ?")
                .bind(label)
                .bind(id)
                .execute(&mut *conn)
                .await?
                .rows_affected();
            if updated == 0 {
                return Err(ItemError::NotFound);
            }
            Ok(())
        }
    }

    #[derive(Clone)]
    struct AppDb {
        db: Database,
        items: ItemStore,
    }

    impl AppDb {
        async fn list_items(&self) -> Result<Vec<Item>, sqlx::Error> {
            self.items.list(self.db.readers()).await
        }

        async fn create_item(&self, item: NewItem) -> Result<Item, DbError> {
            let items = self.items.clone();
            self.db
                .write(move |conn, now| {
                    Box::pin(async move { Ok(items.create(conn, &item, now).await?) })
                })
                .await
        }

        async fn rename_item(&self, id: i64, label: String) -> Result<(), DbError> {
            let items = self.items.clone();
            self.db
                .mutations()
                .write(move |conn, _| {
                    Box::pin(async move { Ok(items.rename(conn, id, &label).await?) })
                })
                .await
        }
    }

    let tmp = TempDir::new().unwrap();
    let (db, writer) = Database::open(
        OpenOptions::new(tmp.path().join("closure.db"), 2),
        async |conn| {
            sqlx::query(
                "CREATE TABLE items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    label TEXT NOT NULL UNIQUE,
                    priority INTEGER NOT NULL,
                    notes TEXT,
                    created_at INTEGER NOT NULL
                )",
            )
            .execute(&mut *conn)
            .await?;
            Ok(())
        },
        Arc::new(NoopObserver),
    )
    .await
    .unwrap();

    let pinned = time::OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
    db.mutations().clock().pin(Some(pinned));

    let app_db = AppDb {
        db: db.clone(),
        items: ItemStore,
    };

    let item = app_db
        .create_item(NewItem {
            label: "hull-1".into(),
            priority: 2,
            notes: Some("drydock".into()),
        })
        .await
        .unwrap();
    assert_eq!(item.label, "hull-1");
    assert_eq!(item.created_at, 1_800_000_000);

    let dup = app_db
        .create_item(NewItem {
            label: "hull-1".into(),
            priority: 9,
            notes: None,
        })
        .await;
    assert!(matches!(dup, Err(DbError::Item(ItemError::Duplicate))));

    app_db.rename_item(item.id, "hull-1a".into()).await.unwrap();
    let listed = app_db.list_items().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].label, "hull-1a");

    let _full = db.mutations().fill_queue().await;
    let rejected = app_db.rename_item(item.id, "never".into()).await;
    assert!(matches!(
        rejected,
        Err(DbError::Write(WriteError::Unavailable))
    ));
    drop(_full);

    close(writer).await;
}

#[tokio::test]
async fn read_then_write_waits_for_external_write_lock_via_begin_immediate() {
    use sqlx::{sqlite::SqliteConnectOptions, Connection, SqliteConnection};

    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("immediate.db");
    let (db, writer) = Database::open(
        OpenOptions::new(&path, 4).lock_wait(Duration::from_secs(2)),
        async |conn| {
            sqlx::query("CREATE TABLE items (id INTEGER PRIMARY KEY)")
                .execute(&mut *conn)
                .await?;
            Ok(())
        },
        Arc::new(NoopObserver),
    )
    .await
    .unwrap();

    // Another connection holds SQLite's write lock (like a Litestream checkpoint or peer process).
    let mut external = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&path)
            .busy_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
    let mut ext_tx = external.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("INSERT INTO items VALUES (1)")
        .execute(&mut *ext_tx)
        .await
        .unwrap();

    // A read-then-write transaction under deferred `BEGIN` would read the old snapshot and
    // immediately fail with `SQLITE_BUSY_SNAPSHOT` on INSERT instead of waiting out `lock_wait`.
    // With `BEGIN IMMEDIATE`, it waits until `ext_tx` commits, then sees row 1 and inserts row 2.
    let writer_call = tokio::spawn({
        let db = db.clone();
        async move {
            db.write::<i64, WriteError, _>(move |conn, _| {
                Box::pin(async move {
                    let existing: i64 = sqlx::query_scalar("SELECT count(*) FROM items")
                        .fetch_one(&mut *conn)
                        .await?;
                    sqlx::query("INSERT INTO items VALUES (2)")
                        .execute(&mut *conn)
                        .await?;
                    Ok(existing)
                })
            })
            .await
        }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    ext_tx.commit().await.unwrap();

    let seen_before_insert = bounded(writer_call).await.unwrap().unwrap();
    assert_eq!(
        seen_before_insert, 1,
        "BEGIN IMMEDIATE should wait for the external commit before reading"
    );
    assert_eq!(count(&db, "SELECT count(*) FROM items").await, 2);

    external.close().await.unwrap();
    close(writer).await;
}

#[tokio::test]
async fn external_write_lock_exceeding_lock_wait_returns_busy_and_keeps_writer_alive() {
    use sqlx::{sqlite::SqliteConnectOptions, Connection, SqliteConnection};

    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("busy-survives.db");
    let observer = Arc::new(TestObserver::default());
    let (db, writer) = Database::open(
        OpenOptions::new(&path, 4).lock_wait(Duration::from_millis(80)),
        async |conn| {
            sqlx::query("CREATE TABLE items (id INTEGER PRIMARY KEY)")
                .execute(&mut *conn)
                .await?;
            Ok(())
        },
        observer.clone(),
    )
    .await
    .unwrap();

    let mut external = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&path)
            .busy_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
    let mut ext_tx = external.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("INSERT INTO items VALUES (1)")
        .execute(&mut *ext_tx)
        .await
        .unwrap();

    let busy = bounded(execute(&db, "INSERT INTO items VALUES (2)")).await;
    assert!(
        matches!(&busy, Err(WriteError::Database(err)) if crate::is_sqlite_busy(err)),
        "expected SQLITE_BUSY error, got: {busy:?}"
    );
    assert_eq!(observer.count(WriteOutcome::Failed), 1);
    assert!(!db.mutations().is_closed());

    // Once the external lock releases, the writer is still running and accepts further writes.
    ext_tx.commit().await.unwrap();
    assert_eq!(
        bounded(execute(&db, "INSERT INTO items VALUES (2)"))
            .await
            .unwrap(),
        1
    );
    assert_eq!(count(&db, "SELECT count(*) FROM items").await, 2);

    external.close().await.unwrap();
    close(writer).await;
}

#[test]
fn is_sqlite_busy_matches_busy_and_locked_including_extended_codes() {
    use std::borrow::Cow;
    use std::fmt;

    #[derive(Debug)]
    struct FakeDbError(Option<&'static str>);

    impl fmt::Display for FakeDbError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "fake sqlite error {:?}", self.0)
        }
    }

    impl std::error::Error for FakeDbError {}

    impl sqlx::error::DatabaseError for FakeDbError {
        fn message(&self) -> &str {
            "fake"
        }

        fn code(&self) -> Option<Cow<'_, str>> {
            self.0.map(Cow::Borrowed)
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    let db_err = |code| sqlx::Error::Database(Box::new(FakeDbError(code)));

    for busy_code in ["5", "6", "261", "262", "517"] {
        assert!(
            crate::is_sqlite_busy(&db_err(Some(busy_code))),
            "code {busy_code} should be busy"
        );
    }
    for non_busy_code in [
        None,
        Some(""),
        Some("abc"),
        Some("1"),
        Some("19"),
        Some("256"),
    ] {
        assert!(
            !crate::is_sqlite_busy(&db_err(non_busy_code)),
            "code {non_busy_code:?} should not be busy"
        );
    }
    assert!(!crate::is_sqlite_busy(&sqlx::Error::RowNotFound));
}

#[tokio::test]
async fn mutation_sender_is_closed_tracks_shutdown_and_writer_exit() {
    // Path 1: normal shutdown cancels admission while the writer is still draining.
    let tmp = TempDir::new().unwrap();
    let (db, writer, _) = open_db(&tmp.path().join("closed-shutdown.db"), 4).await;
    assert!(!db.mutations().is_closed());
    db.stop_readiness();
    assert!(
        !db.mutations().is_closed(),
        "stopping readiness must not close write admission"
    );
    let (running, release) = db.mutations().hold();
    bounded(running).await.unwrap();
    let shutdown = CancellationToken::new();
    let mut run = Box::pin(writer.run(shutdown.clone()));
    assert!(poll!(&mut run).is_pending());
    shutdown.cancel();
    assert!(poll!(&mut run).is_pending());
    assert!(
        db.mutations().is_closed(),
        "admission token closed while writer drains"
    );
    release.send(()).unwrap();
    bounded(run).await.unwrap();
    assert!(db.mutations().is_closed());

    // Path 2: writer task exits without cancelling admission (`queue.is_closed()`).
    let (db2, writer2, _) = open_db(&tmp.path().join("closed-abort.db"), 4).await;
    assert!(!db2.mutations().is_closed());
    writer2.abort_for_test().await;
    assert!(
        db2.mutations().is_closed(),
        "dropped writer receiver closes the queue"
    );
}

#[tokio::test]
async fn checkpoint_runs_outside_transactions_without_polluting_tx_metrics() {
    let tmp = TempDir::new().unwrap();
    let observer = Arc::new(TestObserver::default());
    let (db, writer) = Database::open(
        OpenOptions::new(tmp.path().join("checkpoint.db"), 4),
        async |conn| {
            sqlx::query("CREATE TABLE items (id INTEGER PRIMARY KEY)")
                .execute(&mut *conn)
                .await?;
            Ok(())
        },
        observer.clone(),
    )
    .await
    .unwrap();

    bounded(execute(&db, "INSERT INTO items VALUES (1)"))
        .await
        .unwrap();
    assert_eq!(observer.count(WriteOutcome::Committed), 1);
    assert_eq!(observer.durations(), 1);
    assert_eq!(observer.active(), 0);

    // Passive checkpoint checkpoints committed WAL frames without failing with SQLITE_LOCKED
    // and without recording transaction outcome or duration metrics.
    let passive = bounded(db.checkpoint(crate::CheckpointMode::Passive))
        .await
        .unwrap();
    assert_eq!(passive.busy, 0);
    assert!(passive.log_frames >= 1);
    assert_eq!(passive.log_frames, passive.checkpointed_frames);
    assert_eq!(observer.active(), 0);
    assert_eq!(observer.count(WriteOutcome::Committed), 1);
    assert_eq!(observer.count(WriteOutcome::RolledBack), 0);
    assert_eq!(observer.count(WriteOutcome::Failed), 0);
    assert_eq!(observer.durations(), 1);

    // Full, Restart, and Truncate modes also execute cleanly outside a transaction.
    for mode in [
        crate::CheckpointMode::Full,
        crate::CheckpointMode::Restart,
        crate::CheckpointMode::Truncate,
    ] {
        let report = bounded(db.checkpoint(mode)).await.unwrap();
        assert_eq!(report.busy, 0);
        assert!(report.log_frames >= 0);
        assert!(report.checkpointed_frames >= 0);
    }
    assert_eq!(observer.durations(), 1);

    // Full queue rejects checkpoint with Unavailable.
    let _full = db.mutations().fill_queue().await;
    assert!(matches!(
        bounded(db.checkpoint(crate::CheckpointMode::Passive)).await,
        Err(WriteError::Unavailable)
    ));
    drop(_full);

    // Writer stays healthy for subsequent writes, then rejects checkpoint once closed.
    bounded(execute(&db, "INSERT INTO items VALUES (2)"))
        .await
        .unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM items").await, 2);

    close(writer).await;
    assert!(matches!(
        bounded(db.checkpoint(crate::CheckpointMode::Passive)).await,
        Err(WriteError::Unavailable)
    ));
}

#[tokio::test]
async fn drop_active_releases_observer_guard_before_command_reply() {
    struct DropActiveCheck {
        observer: Arc<TestObserver>,
        respond_to: oneshot::Sender<Result<i64, WriteError>>,
    }

    impl crate::WriteCommand for DropActiveCheck {
        fn apply<'a>(self: Box<Self>, cx: &'a mut crate::WriterContext<'_>) -> crate::Applied<'a> {
            Box::pin(async move {
                assert_eq!(self.observer.active(), 1);
                cx.drop_active();
                let active_after = self.observer.active();
                let _ = self.respond_to.send(Ok(active_after));
                Ok(())
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let (db, writer, observer) = open_db(&tmp.path().join("drop-active.db"), 2).await;
    let active_before_return = bounded(db.mutations().send::<_, _, WriteError, _>(
        |respond_to| DropActiveCheck {
            observer: observer.clone(),
            respond_to,
        },
        WriteError::OutcomeUnknown,
    ))
    .await
    .unwrap();
    assert_eq!(active_before_return, 0);
    assert_eq!(observer.active(), 0);
    close(writer).await;
}
