//! The queue, journal and receipt machinery, over this kernel's own test command set. The
//! application's command set, its wire format and the domain changes it applies are tested in
//! `tests/internal/durable/`.
use super::*;
use crate::{Database, NoopObserver, OpenOptions, Writer};
use time::OffsetDateTime;
use tokio::time::{timeout, Duration};

async fn seed_pool(path: &std::path::Path) -> SqlitePool {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
                .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal),
        )
        .await
        .unwrap();
    sqlx::query(RECEIPTS_TABLE_SQL)
        .execute(&pool)
        .await
        .unwrap();
    pool
}

async fn init_receipts_db(path: &std::path::Path) {
    let pool = seed_pool(path).await;
    pool.close().await;
}

async fn open_test_db(path: &std::path::Path, capacity: usize) -> Result<(Database, Writer)> {
    Database::open_durable(
        OpenOptions::new(path, capacity),
        async |conn| {
            sqlx::query(RECEIPTS_TABLE_SQL).execute(conn).await?;
            Ok(())
        },
        Arc::new(NoopObserver),
        test_commands(),
    )
    .await
}

/// The journal takes its queue's name from the command set; these tests use the kernel's own.
fn open_journal(database: &std::path::Path) -> anyhow::Result<(journal::Journal, Vec<Entry>)> {
    Ok(journal::Journal::open(database, TEST_QUEUE)?)
}

async fn barrier(database: &Database) {
    database
        .mutations()
        .execute(vec!["SELECT 1"], None)
        .await
        .unwrap();
}

async fn close(writer: Writer) {
    let stop = CancellationToken::new();
    stop.cancel();
    timeout(Duration::from_secs(60), writer.run(stop))
        .await
        .unwrap()
        .unwrap();
}

/// A database whose durable queue carries the test command set, with the table its applications
/// commit to already created.
async fn setup() -> (tempfile::TempDir, std::path::PathBuf, Database, Writer) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    init_receipts_db(&path).await;
    let (database, writer) = open_test_db(&path, 4).await.unwrap();
    database
        .mutations()
        .execute(vec![APPLICATIONS], None)
        .await
        .unwrap();
    (directory, path, database, writer)
}

/// A payload the test command set accepts, told apart from another by `label`.
fn payload(label: &str) -> Vec<u8> {
    label.as_bytes().to_vec()
}

/// How many applications of `payload` committed.
async fn applications(pool: &SqlitePool, payload: &[u8]) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM durable_test_applications WHERE payload=?")
        .bind(payload)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn rollback_refuses_a_journal_path_it_cannot_inspect() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    assert!(ensure_rollback_safe(&path).await.is_ok());
    assert_eq!(
        journal_path(&path, TEST_QUEUE).unwrap(),
        super::directory(&path)
            .unwrap()
            .join(format!("{TEST_QUEUE}.wal"))
    );

    // An empty `.wal` alongside non-empty non-`.wal` metadata files is safe to roll back.
    let queues = super::directory(&path).unwrap();
    std::fs::create_dir_all(&queues).unwrap();
    let wal = journal_path(&path, TEST_QUEUE).unwrap();
    let lock = queues.join(format!("{TEST_QUEUE}.lock"));
    std::fs::write(&wal, b"").unwrap();
    std::fs::write(&lock, b"non-empty lock metadata").unwrap();
    assert!(ensure_rollback_safe(&path).await.is_ok());

    // Any non-empty `.wal` blocks rollback until drained.
    std::fs::write(&wal, b"pending bytes").unwrap();
    assert!(ensure_rollback_safe(&path).await.is_err());
    std::fs::remove_dir_all(&queues).unwrap();

    // A non-directory parent produces an inspection error without depending on user permissions.
    std::fs::write(&queues, b"preserve this unexpected file").unwrap();
    assert!(ensure_rollback_safe(&path).await.is_err());
    assert_eq!(
        std::fs::read(&queues).unwrap(),
        b"preserve this unexpected file"
    );
}

/// Journaling a payload the command set cannot decode would refuse replay at every later start,
/// so the queue decodes before it appends. A nil operation ID is no identity to retry under.
#[tokio::test]
async fn an_invalid_submission_never_reaches_the_journal() {
    let (_directory, path, database, writer) = setup().await;
    for (id, payload) in [
        (Uuid::new_v4(), Vec::new()),
        (Uuid::nil(), payload("a command under no identity")),
    ] {
        assert!(matches!(
            database.mutations().durable().submit(id, payload).await,
            Err(SubmitError::Invalid)
        ));
    }
    close(writer).await;
    let (_journal, entries) = open_journal(&path).unwrap();
    assert!(entries.is_empty());
}

#[tokio::test]
async fn queue_backpressure_rechecks_receipts_that_commit_after_the_initial_read() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    init_receipts_db(&path).await;
    let writer = seed_pool(&path).await;
    for identical in [true, false] {
        let id = Uuid::new_v4();
        let submitted = payload("the submitted operation");
        let completed = if identical {
            submitted.clone()
        } else {
            payload("a different accepted operation")
        };
        let hash = Sha256::digest(&completed).to_vec();
        let armed = Arc::new(AtomicBool::new(true));
        let published = Arc::new(AtomicBool::new(false));
        let completed_receipt = published.clone();
        let receipt_writer = writer.clone();
        let trigger = armed.clone();
        // The initial SELECT returns no receipt. Before its sole connection becomes reusable,
        // commit a receipt through a separate writer. The fallback SELECT must observe it.
        let readers = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(0)
            .after_release(move |_, _| {
                let publish = trigger.swap(false, Ordering::AcqRel);
                let writer = receipt_writer.clone();
                let hash = hash.clone();
                let published = completed_receipt.clone();
                Box::pin(async move {
                    if publish {
                        sqlx::query("INSERT INTO write_operation_receipts(operation_id,queue,payload_hash,state,completed_at) VALUES(?,?,?,'succeeded','2026-01-01T00:00:00Z')")
                            .bind(id.to_string()).bind(TEST_QUEUE).bind(hash).execute(&writer).await?;
                        published.store(true, Ordering::Release);
                    }
                    Ok(true)
                })
            })
            .connect_lazy_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path).read_only(true));
        let (queue, _receive) = mpsc::channel(1);
        let reserved = queue.clone().try_reserve_owned().unwrap();
        let (inbox, _messages) = mpsc::channel(1);
        let producer = Producer {
            inbox,
            queue,
            closed: CancellationToken::new(),
            readers: readers.clone(),
            index: Arc::new(std::sync::Mutex::new(HashMap::new())),
            commands: test_commands(),
        };
        let result = timeout(Duration::from_secs(10), producer.submit(id, submitted))
            .await
            .unwrap();
        assert!(published.load(Ordering::Acquire));
        assert!(!armed.load(Ordering::Acquire));
        if identical {
            assert_eq!(
                result.unwrap(),
                Receipt {
                    operation_id: id,
                    state: State::Succeeded,
                    error_code: None
                }
            );
        } else {
            assert!(matches!(result, Err(SubmitError::Conflict)), "{result:?}");
        }
        drop(reserved);
        readers.close().await;
    }
    writer.close().await;
}

#[tokio::test]
async fn unapplied_journal_entries_keep_their_capacity_after_the_channel_drains() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    init_receipts_db(&path).await;
    let readers = seed_pool(&path).await;
    let (queue, mut receive) = mpsc::channel(1);
    let (_producer, mut appender, recovery) = open(
        &path,
        1,
        queue.clone(),
        CancellationToken::new(),
        readers.clone(),
        Arc::new(NoopObserver),
        test_commands(),
    )
    .await
    .unwrap();
    assert!(recovery.is_empty());
    let first = Uuid::new_v4();
    let (respond, response) = oneshot::channel();
    appender
        .submit(
            first,
            payload("the first operation"),
            queue.clone().try_reserve_owned().unwrap(),
            respond,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(response.await.unwrap().unwrap().state, State::Queued);
    // Receiving frees the channel place, while this operation still awaits its SQL commit.
    let _executing = receive.recv().await.unwrap();
    let second = Uuid::new_v4();
    let (respond, response) = oneshot::channel();
    appender
        .submit(
            second,
            payload("the second operation"),
            queue.clone().try_reserve_owned().unwrap(),
            respond,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(matches!(response.await.unwrap(), Err(SubmitError::Full)));
    assert!(matches!(
        receive.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(appender.pending.len(), 1);
    drop(appender);
    let (_journal, entries) = open_journal(&path).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, first);
    readers.close().await;
}

/// The payload the digest golden pins, 24 bytes this command set accepts.
const GOLDEN_PAYLOAD: &[u8] = b"a golden durable payload";
/// SHA-256 of [`GOLDEN_PAYLOAD`], as `Entry::hash` returns it and
/// `write_operation_receipts.payload_hash` holds it.
///
/// Written out, never digested again: receipts already committed hold this value, and it is what
/// tells a retry of an accepted operation from a different command filed under the same ID. A
/// digest checked only against its own implementation is not checked.
const GOLDEN_PAYLOAD_HASH: &str =
    "f563926f84ee7bb13e52c8ea542a57c92794c29dc37f0689ff97a96b88be3b56";

/// The digest the receipt commits, against a written-out expectation rather than against
/// `Entry::hash` run a second time, and then against the row a reader of the database sees.
#[tokio::test]
async fn an_entry_hashes_to_the_golden_digest_its_receipt_commits() {
    let entry = Entry {
        id: Uuid::new_v4(),
        sequence: 1,
        written_at_micros: 0,
        payload: GOLDEN_PAYLOAD.to_vec(),
    };
    assert_eq!(hex::encode(entry.hash()), GOLDEN_PAYLOAD_HASH);

    let (_directory, path, database, writer) = setup().await;
    let id = Uuid::new_v4();
    database
        .mutations()
        .durable()
        .submit(id, GOLDEN_PAYLOAD.to_vec())
        .await
        .unwrap();
    barrier(&database).await;
    close(writer).await;
    let pool = seed_pool(&path).await;
    let (hash, receipt) = store::receipt(&pool, id, TEST_QUEUE)
        .await
        .unwrap()
        .unwrap();
    pool.close().await;
    assert_eq!(receipt.state, State::Succeeded);
    assert_eq!(hex::encode(hash), GOLDEN_PAYLOAD_HASH);
}

#[tokio::test]
async fn a_durable_receipt_is_stamped_with_the_writers_clock() {
    let (_directory, path, database, writer) = setup().await;
    let at = OffsetDateTime::from_unix_timestamp(1_894_006_800).unwrap();
    database.mutations().clock().pin(Some(at));
    let id = Uuid::new_v4();
    database
        .mutations()
        .durable()
        .submit(id, payload("stamped with the writer's clock"))
        .await
        .unwrap();
    barrier(&database).await;
    close(writer).await;
    let pool = seed_pool(&path).await;
    let completed: String = sqlx::query_scalar(
        "SELECT completed_at FROM write_operation_receipts WHERE operation_id=?",
    )
    .bind(id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(completed, "2030-01-07T09:00:00Z");
    pool.close().await;
}

#[tokio::test]
async fn replay_accepts_the_committed_payload_and_refuses_a_different_payload_for_its_id() {
    let (_directory, path, database, writer) = setup().await;
    let id = Uuid::new_v4();
    let original = payload("the accepted operation");
    database
        .mutations()
        .durable()
        .submit(id, original.clone())
        .await
        .unwrap();
    barrier(&database).await;
    close(writer).await;
    let pool = seed_pool(&path).await;
    let before = store::receipt(&pool, id, TEST_QUEUE)
        .await
        .unwrap()
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let entry = Entry {
        id,
        sequence: 1,
        written_at_micros: 0,
        payload: original.clone(),
    };
    let operation = test_commands().decode(&original).unwrap();
    store::apply(
        &mut connection,
        &entry,
        operation.as_ref(),
        OffsetDateTime::now_utc(),
        TEST_QUEUE,
    )
    .await
    .unwrap();
    let changed = payload("different data for the same operation");
    let operation = test_commands().decode(&changed).unwrap();
    let entry = Entry {
        payload: changed,
        ..entry
    };
    assert!(matches!(
        store::apply(
            &mut connection,
            &entry,
            operation.as_ref(),
            OffsetDateTime::now_utc(),
            TEST_QUEUE
        )
        .await,
        Err(crate::WriteError::Invariant(
            "durable operation identity mismatch"
        ))
    ));
    drop(connection);
    assert_eq!(
        store::receipt(&pool, id, TEST_QUEUE)
            .await
            .unwrap()
            .unwrap(),
        before
    );
    assert_eq!(applications(&pool, &original).await, 1);
    pool.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_conflicting_retries_cannot_replace_accepted_work_even_when_the_queue_is_full() {
    let (_directory, _path, database, writer) = setup().await;
    let (running, release) = database.mutations().hold();
    timeout(Duration::from_secs(60), running)
        .await
        .unwrap()
        .unwrap();
    let operation = Uuid::new_v4();
    let accepted = payload("the accepted operation");
    database
        .mutations()
        .durable()
        .submit(operation, accepted.clone())
        .await
        .unwrap();
    let capacity = database
        .mutations()
        .queue_for_test()
        .reserve_many(3)
        .await
        .unwrap();
    let mut requests = tokio::task::JoinSet::new();
    for index in 0..32 {
        let producer = database.mutations().durable().clone();
        requests.spawn(async move {
            producer
                .submit(operation, payload(&format!("conflicting request {index}")))
                .await
        });
    }
    timeout(Duration::from_secs(60), async {
        while let Some(result) = requests.join_next().await {
            assert!(matches!(result.unwrap(), Err(SubmitError::Conflict)));
        }
    })
    .await
    .unwrap();
    assert_eq!(
        database
            .mutations()
            .durable()
            .status(operation)
            .await
            .unwrap()
            .unwrap()
            .state,
        State::Queued
    );
    drop(capacity);
    release.send(()).unwrap();
    barrier(&database).await;
    assert_eq!(applications(database.readers(), &accepted).await, 1);
    assert_eq!(
        database
            .mutations()
            .durable()
            .status(operation)
            .await
            .unwrap()
            .unwrap()
            .state,
        State::Succeeded
    );
    close(writer).await;
}

#[tokio::test]
async fn replay_after_commit_before_journal_ack_does_not_repeat_the_business_changes() {
    let (_directory, path, database, writer) = setup().await;
    let operation = Uuid::new_v4();
    let accepted = payload("committed before its acknowledgement");
    database
        .mutations()
        .durable()
        .submit(operation, accepted.clone())
        .await
        .unwrap();
    barrier(&database).await;
    assert_eq!(applications(database.readers(), &accepted).await, 1);
    close(writer).await;
    // Reproduce the journal state left by a crash after the SQL commit and before compaction.
    let (mut journal, _) = open_journal(&path).unwrap();
    journal.append(operation, accepted.clone()).await.unwrap();
    drop(journal);
    let (database, writer) = open_test_db(&path, 4).await.unwrap();
    barrier(&database).await;
    assert_eq!(applications(database.readers(), &accepted).await, 1);
    assert_eq!(
        database
            .mutations()
            .durable()
            .submit(operation, accepted)
            .await
            .unwrap()
            .state,
        State::Succeeded
    );
    assert!(matches!(
        database
            .mutations()
            .durable()
            .submit(operation, payload("different payload"))
            .await,
        Err(SubmitError::Conflict)
    ));
    close(writer).await;
}

#[tokio::test]
async fn full_existing_queue_rejects_without_accepting_or_persisting_an_operation() {
    let (_directory, _path, database, writer) = setup().await;
    let (running, release) = database.mutations().hold();
    timeout(Duration::from_secs(60), running)
        .await
        .unwrap()
        .unwrap();
    let queue = database.mutations().queue_for_test();
    let capacity = queue.reserve_many(4).await.unwrap();
    let operation = Uuid::new_v4();
    assert!(matches!(
        database
            .mutations()
            .durable()
            .submit(operation, payload("refused by a full queue"))
            .await,
        Err(SubmitError::Full)
    ));
    assert!(database
        .mutations()
        .durable()
        .status(operation)
        .await
        .unwrap()
        .is_none());
    drop(capacity);
    release.send(()).unwrap();
    close(writer).await;
}

#[tokio::test]
async fn a_rolled_back_attempt_is_retried_in_the_same_turn_and_commits_once() {
    let (_directory, _path, database, writer) = setup().await;
    let operation = Uuid::new_v4();
    let accepted = payload("retried in the same writer turn");
    // The first attempt rolls back, as if its last statement had failed.
    database.mutations().fail_commit_after(0).await;
    database
        .mutations()
        .durable()
        .submit(operation, accepted.clone())
        .await
        .unwrap();
    barrier(&database).await;
    assert_eq!(applications(database.readers(), &accepted).await, 1);
    assert_eq!(
        database
            .mutations()
            .durable()
            .status(operation)
            .await
            .unwrap()
            .unwrap()
            .state,
        State::Succeeded
    );
    close(writer).await;
}

/// The database at `path`, closed, with `operation` journaled for the next start as if the
/// process had stopped after accepting it.
async fn journaled_for_the_next_start(
    path: &std::path::Path,
    database: Database,
    writer: Writer,
    operation: Uuid,
    payload: Vec<u8>,
) {
    close(writer).await;
    database.readers().close().await;
    drop(database);
    let (mut journal, _) = open_journal(path).unwrap();
    journal.append(operation, payload).await.unwrap();
}

#[tokio::test]
async fn a_journaled_operation_that_always_fails_is_rejected_without_stopping_the_writer() {
    let (_directory, path, database, writer) = setup().await;
    // Every attempt at the operation fails at its own statement and rolls back: the table it
    // records an application in refuses this payload.
    let operation = Uuid::new_v4();
    journaled_for_the_next_start(&path, database, writer, operation, REFUSED.to_vec()).await;

    // Startup replays the entry first; later writes still run.
    let (database, writer) = open_test_db(&path, 4).await.unwrap();
    barrier(&database).await;
    let receipt = database
        .mutations()
        .durable()
        .status(operation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.state, State::Rejected);
    assert_eq!(receipt.error_code.as_deref(), Some("failed"));
    assert_eq!(applications(database.readers(), REFUSED).await, 0);
    close(writer).await;
    let (_journal, entries) = open_journal(&path).unwrap();
    assert!(entries.is_empty(), "the rejected entry is compacted");
}

#[tokio::test]
async fn an_operation_whose_rejection_cannot_commit_stays_journaled_and_the_writer_keeps_running() {
    let (_directory, path, database, writer) = setup().await;
    // Another queue's receipt holds the operation ID with other command data: every attempt
    // breaks the identity invariant, and the rejection's receipt cannot take the ID either.
    let pool = seed_pool(&path).await;
    let operation = Uuid::new_v4();
    sqlx::query("INSERT INTO write_operation_receipts(operation_id,queue,payload_hash,state,completed_at) VALUES(?,'elsewhere',?,'succeeded','2026-01-01T00:00:00Z')")
        .bind(operation.to_string())
        .bind([7u8; 32].as_slice())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let accepted = payload("its own rejection cannot commit");
    journaled_for_the_next_start(&path, database, writer, operation, accepted.clone()).await;

    let (database, writer) = open_test_db(&path, 4).await.unwrap();
    barrier(&database).await;
    assert_eq!(
        database
            .mutations()
            .durable()
            .status(operation)
            .await
            .unwrap()
            .unwrap()
            .state,
        State::Queued
    );
    assert_eq!(applications(database.readers(), &accepted).await, 0);
    close(writer).await;
    let (_journal, entries) = open_journal(&path).unwrap();
    assert_eq!(
        entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        [operation],
        "the next start tries it again"
    );
}

#[tokio::test]
async fn losing_the_acceptance_reply_does_not_cancel_a_submission_owned_by_the_appender() {
    let (_directory, _path, database, writer) = setup().await;
    let operation = Uuid::new_v4();
    let accepted = payload("owned by the append owner");
    let (running, release) = database.mutations().hold();
    timeout(Duration::from_secs(60), running)
        .await
        .unwrap()
        .unwrap();
    let permit = database
        .mutations()
        .queue_for_test()
        .clone()
        .try_reserve_owned()
        .unwrap();
    let (respond_to, response) = oneshot::channel();
    database
        .mutations()
        .durable()
        .inbox
        .try_send(Message::Submit {
            id: operation,
            payload: accepted.clone(),
            permit,
            respond_to,
        })
        .unwrap();
    drop(response);
    assert_eq!(
        database
            .mutations()
            .durable()
            .status(operation)
            .await
            .unwrap()
            .unwrap()
            .state,
        State::Queued
    );
    release.send(()).unwrap();
    barrier(&database).await;
    assert_eq!(applications(database.readers(), &accepted).await, 1);
    close(writer).await;
}

#[tokio::test]
async fn accepted_operation_retries_do_not_need_another_queue_place() {
    let (_directory, _path, database, writer) = setup().await;
    let (running, release) = database.mutations().hold();
    timeout(Duration::from_secs(60), running)
        .await
        .unwrap()
        .unwrap();
    let operation = Uuid::new_v4();
    let accepted = payload("accepted before the queue filled");
    database
        .mutations()
        .durable()
        .submit(operation, accepted.clone())
        .await
        .unwrap();
    let capacity = database
        .mutations()
        .queue_for_test()
        .reserve_many(3)
        .await
        .unwrap();
    assert_eq!(
        database
            .mutations()
            .durable()
            .submit(operation, accepted.clone())
            .await
            .unwrap()
            .state,
        State::Queued
    );
    assert!(matches!(
        database
            .mutations()
            .durable()
            .submit(Uuid::new_v4(), payload("another operation"))
            .await,
        Err(SubmitError::Full)
    ));
    drop(capacity);
    release.send(()).unwrap();
    barrier(&database).await;
    assert_eq!(applications(database.readers(), &accepted).await, 1);
    close(writer).await;
}

/// A read pool whose first `hangs` connection attempts never finish, so each of those reads
/// fails with `PoolTimedOut`, as a saturated read pool does. The counter records every attempt.
fn stalling_readers(
    path: &std::path::Path,
    hangs: u32,
) -> (SqlitePool, Arc<std::sync::atomic::AtomicU32>) {
    use std::sync::atomic::{AtomicU32, Ordering};

    let attempts = Arc::new(AtomicU32::new(0));
    let counter = attempts.clone();
    let readers = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .min_connections(0)
        .acquire_timeout(Duration::from_millis(100))
        .after_connect(move |_, _| {
            let attempt = counter.fetch_add(1, Ordering::AcqRel);
            Box::pin(async move {
                if attempt < hangs {
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        })
        .connect_lazy_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(path)
                .read_only(true),
        );
    (readers, attempts)
}

/// Hand `id` straight to the append owner, as `Producer::submit` does after its own reads.
async fn hand_to_appender(
    producer: &Producer,
    queue: &mpsc::Sender<Admitted>,
    id: Uuid,
) -> oneshot::Receiver<std::result::Result<Receipt, SubmitError>> {
    let (respond_to, response) = oneshot::channel();
    producer
        .inbox
        .send(Message::Submit {
            id,
            payload: payload("handed to the append owner"),
            permit: queue.clone().try_reserve_owned().unwrap(),
            respond_to,
        })
        .await
        .unwrap_or_else(|_| panic!("append owner inbox closed"));
    response
}

async fn open_appender(
    path: &std::path::Path,
    readers: SqlitePool,
) -> (
    Producer,
    Appender,
    mpsc::Sender<Admitted>,
    mpsc::Receiver<Admitted>,
) {
    let (queue, receive) = mpsc::channel(4);
    let (producer, appender, recovery) = open(
        path,
        4,
        queue.clone(),
        CancellationToken::new(),
        readers,
        Arc::new(NoopObserver),
        test_commands(),
    )
    .await
    .unwrap();
    assert!(recovery.is_empty());
    (producer, appender, queue, receive)
}

#[tokio::test]
async fn a_transient_receipt_read_failure_is_retried_and_the_submission_is_accepted() {
    use std::sync::atomic::Ordering;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    init_receipts_db(&path).await;
    let (readers, attempts) = stalling_readers(&path, 1);
    let (producer, appender, queue, mut receive) = open_appender(&path, readers.clone()).await;
    let stop = CancellationToken::new();
    let running = tokio::spawn(appender.run(stop.clone()));
    let id = Uuid::new_v4();
    let response = hand_to_appender(&producer, &queue, id).await;
    let receipt = timeout(Duration::from_secs(10), response)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(receipt.state, State::Queued);
    // One read timed out on the pool, and the retry connected.
    assert_eq!(attempts.load(Ordering::Acquire), 2);
    let admitted = timeout(Duration::from_secs(10), receive.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(admitted.command.durable_operation(), Some(id));
    assert_eq!(
        producer
            .status(id)
            .await
            .unwrap()
            .map(|receipt| receipt.state),
        Some(State::Queued)
    );
    stop.cancel();
    timeout(Duration::from_secs(10), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (_journal, entries) = open_journal(&path).unwrap();
    assert_eq!(
        entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        [id]
    );
    readers.close().await;
}

#[tokio::test]
async fn a_persistent_receipt_read_failure_refuses_that_submission_and_the_appender_serves_the_next(
) {
    use std::sync::atomic::Ordering;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    init_receipts_db(&path).await;
    let (readers, attempts) = stalling_readers(&path, READ_RETRIES + 1);
    let (producer, appender, queue, mut receive) = open_appender(&path, readers.clone()).await;
    let stop = CancellationToken::new();
    let running = tokio::spawn(appender.run(stop.clone()));
    let refused = Uuid::new_v4();
    let response = hand_to_appender(&producer, &queue, refused).await;
    let result = timeout(Duration::from_secs(10), response)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(SubmitError::Storage)), "{result:?}");
    assert_eq!(attempts.load(Ordering::Acquire), READ_RETRIES + 1);
    assert!(matches!(
        receive.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(!running.is_finished());
    let accepted = Uuid::new_v4();
    let response = hand_to_appender(&producer, &queue, accepted).await;
    let receipt = timeout(Duration::from_secs(10), response)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(receipt.state, State::Queued);
    stop.cancel();
    timeout(Duration::from_secs(10), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (_journal, entries) = open_journal(&path).unwrap();
    assert_eq!(
        entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        [accepted]
    );
    readers.close().await;
}

#[tokio::test]
async fn a_cancelled_appender_answers_a_failed_receipt_read_without_retrying() {
    use std::sync::atomic::Ordering;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    init_receipts_db(&path).await;
    let (readers, attempts) = stalling_readers(&path, u32::MAX);
    let (producer, appender, queue, _receive) = open_appender(&path, readers.clone()).await;
    let response = hand_to_appender(&producer, &queue, Uuid::new_v4()).await;
    let stop = CancellationToken::new();
    stop.cancel();
    timeout(Duration::from_secs(10), appender.run(stop))
        .await
        .unwrap()
        .unwrap();
    let result = response.await.unwrap();
    assert!(matches!(result, Err(SubmitError::Storage)), "{result:?}");
    assert_eq!(attempts.load(Ordering::Acquire), 1);
    readers.close().await;
}

#[tokio::test]
async fn a_corrupt_receipt_stops_the_appender() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    init_receipts_db(&path).await;
    let id = Uuid::new_v4();
    let pool = seed_pool(&path).await;
    let mut connection = pool.acquire().await.unwrap();
    // Only a damaged database holds a state outside the column's CHECK.
    sqlx::query("PRAGMA ignore_check_constraints=ON")
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query("INSERT INTO write_operation_receipts(operation_id,queue,payload_hash,state,completed_at) VALUES(?,?,zeroblob(32),'garbled','2026-01-01T00:00:00Z')")
        .bind(id.to_string())
        .bind(TEST_QUEUE)
        .execute(&mut *connection)
        .await
        .unwrap();
    drop(connection);
    let (producer, appender, queue, _receive) = open_appender(&path, pool.clone()).await;
    let running = tokio::spawn(appender.run(CancellationToken::new()));
    let response = hand_to_appender(&producer, &queue, id).await;
    let error = timeout(Duration::from_secs(10), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("durable receipt is corrupt"),
        "{error:#}"
    );
    assert!(response.await.is_err());
    pool.close().await;
}

#[tokio::test]
async fn durable_database_exposes_try_durable_handle() {
    let (_directory, _path, database, writer) = setup().await;
    assert!(database.mutations().try_durable().is_some());
    close(writer).await;
}

#[tokio::test]
async fn appender_deduplicates_matching_and_rejects_conflicting_resubmissions() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    init_receipts_db(&path).await;
    let pool = seed_pool(&path).await;
    let (producer, appender, queue, mut receive) = open_appender(&path, pool.clone()).await;
    let stop = CancellationToken::new();
    let running = tokio::spawn(appender.run(stop.clone()));
    let id = Uuid::new_v4();

    // First direct submission to the appender queues cleanly.
    let first_rx = hand_to_appender(&producer, &queue, id).await;
    let first = timeout(Duration::from_secs(10), first_rx)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.state, State::Queued);
    let _admitted = receive.recv().await.unwrap();

    // Re-submitting the identical payload directly to the appender returns the queued receipt.
    let retry_rx = hand_to_appender(&producer, &queue, id).await;
    let retry = timeout(Duration::from_secs(10), retry_rx)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(retry, first);

    // Re-submitting a different payload for the same ID directly to the appender fails with Conflict.
    let (respond_to, response) = oneshot::channel();
    producer
        .inbox
        .send(Message::Submit {
            id,
            payload: payload("different payload under same id"),
            permit: queue.clone().try_reserve_owned().unwrap(),
            respond_to,
        })
        .await
        .unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(10), response)
            .await
            .unwrap()
            .unwrap(),
        Err(SubmitError::Conflict)
    ));

    stop.cancel();
    timeout(Duration::from_secs(10), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}

#[tokio::test]
async fn writer_stops_when_durable_appender_dies_while_admission_is_open() {
    let (_directory, path, database, writer) = setup().await;
    let (running, release) = database.mutations().hold();
    timeout(Duration::from_secs(10), running)
        .await
        .unwrap()
        .unwrap();

    // Queue a valid durable operation behind the hold.
    let valid = Uuid::new_v4();
    database
        .mutations()
        .durable()
        .submit(valid, payload("queued before appender dies"))
        .await
        .unwrap();

    // Trigger the appender to exit on a corrupt receipt while admission is still open.
    let bad = Uuid::new_v4();
    let pool = seed_pool(&path).await;
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("PRAGMA ignore_check_constraints=ON")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO write_operation_receipts(operation_id,queue,payload_hash,state,completed_at) VALUES(?,?,zeroblob(32),'garbled','2026-01-01T00:00:00Z')")
        .bind(bad.to_string())
        .bind(TEST_QUEUE)
        .execute(&mut *conn)
        .await
        .unwrap();
    drop(conn);
    pool.close().await;

    let (respond_to, response) = oneshot::channel();
    database
        .mutations()
        .durable()
        .inbox
        .try_send(Message::Submit {
            id: bad,
            payload: payload("triggers corrupt receipt"),
            permit: database
                .mutations()
                .queue_for_test()
                .clone()
                .try_reserve_owned()
                .unwrap(),
            respond_to,
        })
        .unwrap();
    // Wait until the appender exits and drops the reply channel.
    assert!(timeout(Duration::from_secs(10), response)
        .await
        .unwrap()
        .is_err());

    // Release the hold: the writer commits `valid`, tries to notify the dead appender while
    // admission is still open, and must fail closed instead of continuing to accept writes.
    release.send(()).unwrap();
    let probe = timeout(
        Duration::from_secs(10),
        database.mutations().execute(vec!["SELECT 1"], None),
    )
    .await
    .unwrap();
    assert!(
        probe.is_err(),
        "writer kept serving writes after durable appender died: {probe:?}"
    );
    let error = timeout(
        Duration::from_secs(10),
        writer.run(CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("durable append owner stopped"),
        "{error:#}"
    );
}

#[test]
fn backoff_bounds_growth_cap_zero_base_and_attempt_limit() {
    // Zero max_attempts cannot retry.
    let empty = Backoff::new(Duration::from_millis(10), Duration::from_millis(100), 0);
    assert!(!empty.can_retry());

    // Zero base returns Duration::ZERO without panicking on empty range.
    let mut zero = Backoff::new(Duration::ZERO, Duration::from_millis(100), 2);
    assert!(zero.can_retry());
    assert_eq!(zero.next_delay(), Duration::ZERO);
    assert!(zero.can_retry());
    assert_eq!(zero.next_delay(), Duration::ZERO);
    assert!(!zero.can_retry());

    // Attempt 0 is bounded by base (10ms); attempt 1 doubles ceiling (20ms); attempt 2+ clamps at cap (25ms).
    let base = Duration::from_millis(10);
    let cap = Duration::from_millis(25);
    let mut saw_nonzero_attempt0 = false;
    let mut saw_above_base_attempt1 = false;
    let mut saw_above_double_attempt2 = false;
    for _ in 0..128 {
        let mut backoff = Backoff::new(base, cap, 3);
        assert!(backoff.can_retry());
        let d0 = backoff.next_delay();
        assert!(d0 < base, "attempt 0 delay {d0:?} exceeded base {base:?}");
        if !d0.is_zero() {
            saw_nonzero_attempt0 = true;
        }

        assert!(backoff.can_retry());
        let d1 = backoff.next_delay();
        assert!(
            d1 < base * 2,
            "attempt 1 delay {d1:?} exceeded doubled base {:?}",
            base * 2
        );
        if d1 >= base {
            saw_above_base_attempt1 = true;
        }

        assert!(backoff.can_retry());
        let d2 = backoff.next_delay();
        assert!(d2 < cap, "attempt 2 delay {d2:?} exceeded cap {cap:?}");
        if d2 >= base * 2 {
            saw_above_double_attempt2 = true;
        }
        assert!(!backoff.can_retry());
    }
    assert!(saw_nonzero_attempt0, "expected jittered non-zero delay");
    assert!(
        saw_above_base_attempt1,
        "expected exponential ceiling growth on attempt 1"
    );
    assert!(
        saw_above_double_attempt2,
        "expected ceiling growth up to cap on attempt 2"
    );
}
