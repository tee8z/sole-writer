//! Property-based tests exercising `sole-writer`'s public API under randomized workloads:
//!
//! 1. Concurrent linearizability, idempotent key retries, and atomic rollback via `sole_writer::write!`.
//! 2. Durable journal idempotency, conflict detection, and crash/restart replay (under `durable`).
#![cfg(feature = "sqlx-sqlite")]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use proptest::prelude::*;
use sole_writer::{Database, NoopObserver, OpenOptions, WriteError};
use tempfile::TempDir;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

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

#[derive(Debug, thiserror::Error)]
enum StoreError {
    #[error("intentional rollback")]
    Abort,
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error(transparent)]
    Write(#[from] WriteError),
}

#[derive(Clone, Default)]
struct KvStore;

impl KvStore {
    async fn create_idempotent(
        &self,
        conn: &mut sqlx::SqliteConnection,
        key: &str,
        value: i64,
    ) -> Result<i64, StoreError> {
        if let Some(existing) =
            sqlx::query_scalar::<_, i64>("SELECT id FROM entries WHERE idem_key = ?")
                .bind(key)
                .fetch_optional(&mut *conn)
                .await?
        {
            return Ok(existing);
        }
        let id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO entries(idem_key, value) VALUES (?, ?) RETURNING id",
        )
        .bind(key)
        .bind(value)
        .fetch_one(&mut *conn)
        .await?;
        Ok(id)
    }

    async fn failing_atomic(
        &self,
        conn: &mut sqlx::SqliteConnection,
        key: &str,
    ) -> Result<(), StoreError> {
        sqlx::query("INSERT INTO scratch(tag) VALUES (?)")
            .bind(key)
            .execute(&mut *conn)
            .await?;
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
    async fn create_idempotent(&self, key: String, value: i64) -> Result<i64, StoreError> {
        self.kv.create_idempotent(conn, &key, value).await
    }

    #[cfg(not(feature = "macros"))]
    async fn create_idempotent(&self, key: String, value: i64) -> Result<i64, StoreError> {
        let kv = self.kv.clone();
        self.db
            .write(move |conn, _| {
                Box::pin(async move { kv.create_idempotent(conn, &key, value).await })
            })
            .await
    }

    #[cfg(feature = "macros")]
    #[sole_writer::write(conn)]
    async fn failing_atomic(&self, key: String) -> Result<(), StoreError> {
        self.kv.failing_atomic(conn, &key).await
    }

    #[cfg(not(feature = "macros"))]
    async fn failing_atomic(&self, key: String) -> Result<(), StoreError> {
        let kv = self.kv.clone();
        self.db
            .write(move |conn, _| Box::pin(async move { kv.failing_atomic(conn, &key).await }))
            .await
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn concurrent_writes_are_linearizable_idempotent_and_roll_back_atomically(
        ops in proptest::collection::vec(op_strategy(), 1..40),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let tmp = TempDir::new().unwrap();
            let (db, writer) = Database::open(
                OpenOptions::new(tmp.path().join("prop.db"), 128)
                    .queue_wait(Duration::from_secs(30)),
                async |conn| {
                    sqlx::query(
                        "CREATE TABLE entries (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            idem_key TEXT NOT NULL UNIQUE,
                            value INTEGER NOT NULL
                        );
                        CREATE TABLE scratch (tag TEXT NOT NULL);",
                    )
                    .execute(&mut *conn)
                    .await?;
                    Ok(())
                },
                Arc::new(NoopObserver),
            )
            .await
            .unwrap();

            let app = TestDb {
                db: db.clone(),
                kv: KvStore,
            };

            let mut expected_keys = BTreeSet::new();
            let mut handles = Vec::with_capacity(ops.len());
            for op in ops {
                let app = app.clone();
                match op {
                    Op::CreateIdempotent { key, value } => {
                        let key_str = format!("k-{key}");
                        expected_keys.insert(key_str.clone());
                        handles.push(tokio::spawn(async move {
                            let id = app.create_idempotent(key_str.clone(), value).await.unwrap();
                            // Retrying the exact same idempotency key must always return the same ID.
                            let retry_id = app.create_idempotent(key_str.clone(), value + 1).await.unwrap();
                            assert_eq!(id, retry_id);
                            Some((key_str, id))
                        }));
                    }
                    Op::FailingAtomic { key } => {
                        let tag = format!("abort-{key}");
                        handles.push(tokio::spawn(async move {
                            let res = app.failing_atomic(tag).await;
                            assert!(matches!(res, Err(StoreError::Abort)));
                            None
                        }));
                    }
                }
            }

            let mut observed_ids: BTreeMap<String, i64> = BTreeMap::new();
            for handle in handles {
                if let Some((k, id)) = handle.await.unwrap() {
                    if let Some(&prev) = observed_ids.get(&k) {
                        assert_eq!(prev, id, "idempotent key {k} produced two distinct IDs");
                    } else {
                        observed_ids.insert(k, id);
                    }
                }
            }

            // Every failing atomic transaction rolled back completely: scratch table must be empty.
            let scratch_count: i64 = sqlx::query_scalar("SELECT count(*) FROM scratch")
                .fetch_one(db.readers())
                .await
                .unwrap();
            assert_eq!(scratch_count, 0);

            // Stored entries must match the exact set of created keys and returned IDs.
            let rows: Vec<(i64, String)> =
                sqlx::query_as("SELECT id, idem_key FROM entries ORDER BY id")
                    .fetch_all(db.readers())
                    .await
                    .unwrap();
            assert_eq!(rows.len(), expected_keys.len());
            for (id, key) in rows {
                assert_eq!(observed_ids.get(&key), Some(&id));
            }

            let stop = CancellationToken::new();
            stop.cancel();
            timeout(Duration::from_secs(30), writer.run(stop))
                .await
                .unwrap()
                .unwrap();
        });
    }
}

#[cfg(feature = "durable")]
mod durable_properties {
    use super::*;
    use sole_writer::durable::{
        MessageCodec, Operation, Outcome, Replayed, State, SubmitError, RECEIPTS_TABLE_SQL,
    };
    use uuid::Uuid;

    struct AppendCommands;

    struct AppendOp(String);

    impl Operation for AppendOp {
        fn apply<'a>(
            &'a self,
            conn: &'a mut sqlx::SqliteConnection,
            _now: time::OffsetDateTime,
        ) -> Replayed<'a> {
            Box::pin(async move {
                sqlx::query("INSERT INTO log(msg) VALUES (?)")
                    .bind(&self.0)
                    .execute(&mut *conn)
                    .await?;
                Ok(Outcome::Succeeded)
            })
        }
    }

    impl MessageCodec for AppendCommands {
        fn queue(&self) -> &'static str {
            "prop"
        }

        fn decode(&self, payload: &[u8]) -> anyhow::Result<Box<dyn Operation>> {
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
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(async move {
                let tmp = TempDir::new().unwrap();
                let path = tmp.path().join("durable-prop.db");
                let ids: Vec<Uuid> = (1u128..=8).map(Uuid::from_u128).collect();

                let (db, writer) = Database::open_durable(
                    OpenOptions::new(&path, 64),
                    async |conn| {
                        sqlx::query(RECEIPTS_TABLE_SQL).execute(&mut *conn).await?;
                        sqlx::query("CREATE TABLE IF NOT EXISTS log(id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT NOT NULL)")
                            .execute(&mut *conn)
                            .await?;
                        Ok(())
                    },
                    Arc::new(NoopObserver),
                    Arc::new(AppendCommands),
                )
                .await
                .unwrap();

                let mut first_payload: BTreeMap<Uuid, Vec<u8>> = BTreeMap::new();
                for DurableStep::Submit { slot, payload } in steps {
                    let op_id = ids[slot as usize];
                    let bytes = format!("p-{payload}").into_bytes();
                    let res = db.mutations().durable().submit(op_id, bytes.clone()).await;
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

                // Clean shutdown drains every admitted durable entry.
                let stop = CancellationToken::new();
                stop.cancel();
                timeout(Duration::from_secs(30), writer.run(stop))
                    .await
                    .unwrap()
                    .unwrap();
                drop(db);

                // Reopen from disk and verify exact state + receipts with zero double-application.
                let (db2, writer2) = Database::open_durable(
                    OpenOptions::new(&path, 64),
                    async |_| Ok(()),
                    Arc::new(NoopObserver),
                    Arc::new(AppendCommands),
                )
                .await
                .unwrap();

                let log_count: i64 = sqlx::query_scalar("SELECT count(*) FROM log")
                    .fetch_one(db2.readers())
                    .await
                    .unwrap();
                assert_eq!(log_count as usize, first_payload.len());

                for (op_id, bytes) in &first_payload {
                    let status = db2.mutations().durable().status(*op_id).await.unwrap().unwrap();
                    assert_eq!(status.state, State::Succeeded);
                    // Post-restart retry with same payload still returns Succeeded without re-inserting.
                    let retry = db2.mutations().durable().submit(*op_id, bytes.clone()).await.unwrap();
                    assert_eq!(retry.state, State::Succeeded);
                }

                let log_count_after: i64 = sqlx::query_scalar("SELECT count(*) FROM log")
                    .fetch_one(db2.readers())
                    .await
                    .unwrap();
                assert_eq!(log_count_after as usize, first_payload.len());

                let stop2 = CancellationToken::new();
                stop2.cancel();
                timeout(Duration::from_secs(30), writer2.run(stop2))
                    .await
                    .unwrap()
                    .unwrap();
            });
        }
    }
}
