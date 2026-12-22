//! Property-based tests exercising `sole_writer::rusqlite` under randomized concurrent OS-thread
//! workloads: linearizability, idempotent key retries, and multi-statement atomic rollback.
#![cfg(feature = "rusqlite")]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{mpsc, Arc},
    thread,
    time::Duration,
};

use proptest::prelude::*;
use rusqlite::{params, Connection, OptionalExtension};
use sole_writer::{
    rusqlite::{Database, WriteError, Writer},
    NoopObserver, OpenOptions,
};
use tempfile::TempDir;

fn shutdown_bounded(writer: Writer) {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(writer.shutdown());
    });
    rx.recv_timeout(Duration::from_secs(3))
        .expect("writer.shutdown() timed out")
        .unwrap();
}

#[derive(Debug, Clone)]
enum Op {
    /// Insert with an idempotency key; repeated retries with the same key return the original ID.
    CreateIdempotent { key: u8, value: i64 },
    /// Attempt a multi-statement write that inserts a scratch row then errors — must leave no trace.
    FailingAtomic { key: u8 },
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u8..12, -1000i64..1000).prop_map(|(key, value)| Op::CreateIdempotent { key, value }),
        (0u8..12).prop_map(|key| Op::FailingAtomic { key }),
    ]
}

#[derive(Debug)]
enum StoreError {
    Abort,
    Sqlite(rusqlite::Error),
    Write(WriteError),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Abort => f.write_str("intentional rollback"),
            Self::Sqlite(err) => write!(f, "{err}"),
            Self::Write(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<rusqlite::Error> for StoreError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sqlite(err)
    }
}

impl From<WriteError> for StoreError {
    fn from(err: WriteError) -> Self {
        Self::Write(err)
    }
}

#[derive(Clone, Default)]
struct KvStore;

impl KvStore {
    fn create_idempotent(
        &self,
        conn: &Connection,
        key: &str,
        value: i64,
    ) -> Result<i64, StoreError> {
        if let Some(existing) = conn
            .query_row("SELECT id FROM entries WHERE idem_key = ?1", [key], |row| {
                row.get::<_, i64>(0)
            })
            .optional()?
        {
            return Ok(existing);
        }
        let id: i64 = conn.query_row(
            "INSERT INTO entries(idem_key, value) VALUES (?1, ?2) RETURNING id",
            params![key, value],
            |row| row.get(0),
        )?;
        Ok(id)
    }

    fn failing_atomic(&self, conn: &Connection, key: &str) -> Result<(), StoreError> {
        conn.execute("INSERT INTO scratch(tag) VALUES (?1)", [key])?;
        Err(StoreError::Abort)
    }
}

#[derive(Clone)]
struct TestDb {
    db: Database,
    kv: KvStore,
}

impl TestDb {
    #[cfg(feature = "macros")]
    #[sole_writer::write(conn)]
    fn create_idempotent(&self, key: String, value: i64) -> Result<i64, StoreError> {
        self.kv.create_idempotent(conn, &key, value)
    }

    #[cfg(not(feature = "macros"))]
    fn create_idempotent(&self, key: String, value: i64) -> Result<i64, StoreError> {
        let kv = self.kv.clone();
        self.db
            .write(move |conn, _| kv.create_idempotent(conn, &key, value))
    }

    #[cfg(feature = "macros")]
    #[sole_writer::write(conn)]
    fn failing_atomic(&self, key: String) -> Result<(), StoreError> {
        self.kv.failing_atomic(conn, &key)
    }

    #[cfg(not(feature = "macros"))]
    fn failing_atomic(&self, key: String) -> Result<(), StoreError> {
        let kv = self.kv.clone();
        self.db.write(move |conn, _| kv.failing_atomic(conn, &key))
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn concurrent_writes_are_linearizable_idempotent_and_roll_back_atomically(
        ops in proptest::collection::vec(op_strategy(), 1..40),
    ) {
        let tmp = TempDir::new().unwrap();
        let (db, writer) = Database::open(
            OpenOptions::new(tmp.path().join("prop.db"), 128)
                .queue_wait(Duration::from_secs(30)),
            |conn| -> rusqlite::Result<()> {
                conn.execute_batch(
                    "CREATE TABLE entries (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        idem_key TEXT NOT NULL UNIQUE,
                        value INTEGER NOT NULL
                    );
                    CREATE TABLE scratch (tag TEXT NOT NULL);",
                )
            },
            Arc::new(NoopObserver),
        )
        .unwrap();

        let app = TestDb {
            db: db.clone(),
            kv: KvStore,
        };

        // Partition randomized operations across 4 OS threads to exercise real concurrent
        // contention without spawning 40 threads per proptest case.
        let mut expected_keys = BTreeSet::new();
        let mut buckets: [Vec<Op>; 4] = Default::default();
        for (idx, op) in ops.into_iter().enumerate() {
            if let Op::CreateIdempotent { key, .. } = op {
                expected_keys.insert(format!("k-{key}"));
            }
            buckets[idx % buckets.len()].push(op);
        }

        let mut handles = Vec::with_capacity(buckets.len());
        for bucket in buckets {
            if bucket.is_empty() {
                continue;
            }
            let app = app.clone();
            handles.push(thread::spawn(move || {
                let mut local_ids = Vec::new();
                for op in bucket {
                    match op {
                        Op::CreateIdempotent { key, value } => {
                            let key_str = format!("k-{key}");
                            let id = app.create_idempotent(key_str.clone(), value).unwrap();
                            // Retrying the same idempotency key must always return the same ID.
                            let retry_id =
                                app.create_idempotent(key_str.clone(), value + 1).unwrap();
                            assert_eq!(id, retry_id);
                            local_ids.push((key_str, id));
                        }
                        Op::FailingAtomic { key } => {
                            let tag = format!("abort-{key}");
                            let res = app.failing_atomic(tag);
                            assert!(matches!(res, Err(StoreError::Abort)));
                        }
                    }
                }
                local_ids
            }));
        }

        let mut observed_ids: BTreeMap<String, i64> = BTreeMap::new();
        for handle in handles {
            for (k, id) in handle.join().unwrap() {
                if let Some(&prev) = observed_ids.get(&k) {
                    assert_eq!(prev, id, "idempotent key {k} produced two distinct IDs");
                } else {
                    observed_ids.insert(k, id);
                }
            }
        }

        // Every failing atomic transaction rolled back completely: scratch table must be empty.
        let scratch_count: i64 = db
            .read(|conn| conn.query_row("SELECT count(*) FROM scratch", [], |r| r.get(0)))
            .unwrap();
        assert_eq!(scratch_count, 0);

        // Stored entries must match the exact set of created keys and returned IDs.
        let rows: Vec<(i64, String)> = db
            .read(|conn| {
                let mut stmt = conn.prepare("SELECT id, idem_key FROM entries ORDER BY id")?;
                let iter = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                iter.collect()
            })
            .unwrap();
        assert_eq!(rows.len(), expected_keys.len());
        for (id, key) in rows {
            assert_eq!(observed_ids.get(&key), Some(&id));
        }

        shutdown_bounded(writer);
    }
}

#[cfg(feature = "durable")]
mod durable_properties {
    use super::*;
    use sole_writer::rusqlite::durable::{
        MessageCodec, Operation, Outcome, State, SubmitError, RECEIPTS_TABLE_SQL,
    };
    use std::time::{Instant, SystemTime};
    use uuid::Uuid;

    struct AppendCommands;
    struct AppendOp(String);

    impl Operation for AppendOp {
        fn apply(
            &self,
            conn: &mut rusqlite::Transaction<'_>,
            _now: SystemTime,
        ) -> Result<Outcome, WriteError> {
            conn.execute("INSERT INTO log(msg) VALUES (?1)", [self.0.as_str()])?;
            Ok(Outcome::Succeeded)
        }
    }

    impl MessageCodec for AppendCommands {
        fn queue(&self) -> &'static str {
            "prop"
        }

        fn decode(
            &self,
            payload: &[u8],
        ) -> Result<Box<dyn Operation>, Box<dyn std::error::Error + Send + Sync + 'static>>
        {
            let text = std::str::from_utf8(payload)?.to_owned();
            Ok(Box::new(AppendOp(text)))
        }
    }

    #[derive(Debug, Clone)]
    enum DurableStep {
        Submit { slot: u8, payload: u8 },
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        #[test]
        fn durable_submissions_preserve_idempotency_and_survive_restart(
            steps in proptest::collection::vec(
                (0u8..8, 0u8..4).prop_map(|(slot, payload)| DurableStep::Submit { slot, payload }),
                1..24,
            ),
        ) {
            let tmp = TempDir::new().unwrap();
            let path = tmp.path().join("durable-prop.db");
            let ids: Vec<Uuid> = (1u128..=8).map(Uuid::from_u128).collect();

            let (db, writer) = Database::open_durable(
                OpenOptions::new(&path, 64),
                |conn| -> rusqlite::Result<()> {
                    conn.execute_batch(RECEIPTS_TABLE_SQL)?;
                    conn.execute_batch(
                        "CREATE TABLE IF NOT EXISTS log (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            msg TEXT NOT NULL
                        );",
                    )
                },
                Arc::new(NoopObserver),
                Arc::new(AppendCommands),
            )
            .unwrap();

            let mut first_payload: BTreeMap<Uuid, Vec<u8>> = BTreeMap::new();
            for DurableStep::Submit { slot, payload } in steps {
                let op_id = ids[slot as usize];
                let bytes = format!("p-{payload}").into_bytes();
                let res = db.mutations().durable().submit(op_id, bytes.clone());
                match first_payload.get(&op_id) {
                    None => {
                        let receipt = res.expect("fresh durable submission must succeed");
                        assert_eq!(receipt.operation_id, op_id);
                        first_payload.insert(op_id, bytes);
                    }
                    Some(original) if original == &bytes => {
                        let receipt = res.expect("identical retry must return receipt");
                        assert_eq!(receipt.operation_id, op_id);
                    }
                    Some(_) => {
                        assert!(
                            matches!(res, Err(SubmitError::Conflict)),
                            "conflicting payload for {op_id} must fail with Conflict, got {res:?}"
                        );
                    }
                }
            }

            // Wait for every submitted operation to finish before shutdown, or let shutdown drain.
            shutdown_bounded(writer);
            drop(db);

            // Reopen from disk and verify exact state + receipts with zero double-application.
            let (db2, writer2) = Database::open_durable(
                OpenOptions::new(&path, 64),
                |_| Ok::<(), rusqlite::Error>(()),
                Arc::new(NoopObserver),
                Arc::new(AppendCommands),
            )
            .unwrap();

            let log_count: i64 = db2
                .read(|conn| conn.query_row("SELECT count(*) FROM log", [], |r| r.get(0)))
                .unwrap();
            assert_eq!(log_count as usize, first_payload.len());

            for (op_id, bytes) in &first_payload {
                let deadline = Instant::now() + Duration::from_secs(5);
                let status = loop {
                    if let Some(r) = db2.mutations().durable().status(*op_id).unwrap() {
                        if r.state != State::Queued {
                            break r;
                        }
                    }
                    assert!(Instant::now() < deadline);
                    thread::sleep(Duration::from_millis(5));
                };
                assert_eq!(status.state, State::Succeeded);
                // Post-restart retry with same payload returns Succeeded without re-inserting.
                let retry = db2
                    .mutations()
                    .durable()
                    .submit(*op_id, bytes.clone())
                    .unwrap();
                assert_eq!(retry.state, State::Succeeded);
            }

            let log_count_after: i64 = db2
                .read(|conn| conn.query_row("SELECT count(*) FROM log", [], |r| r.get(0)))
                .unwrap();
            assert_eq!(log_count_after as usize, first_payload.len());

            shutdown_bounded(writer2);
        }
    }
}
