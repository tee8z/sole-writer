#![cfg(any(feature = "sqlx-sqlite", feature = "rusqlite"))]

use sole_writer::{OpenOptions, WriteOutcome, WriterObserver};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Default)]
struct Counter(AtomicUsize);

impl WriterObserver for Counter {
    fn on_outcome(&self, outcome: WriteOutcome) {
        if outcome == WriteOutcome::Committed {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

struct Store;
enum Request {
    Create,
    Rename,
}
const SCHEMA: &str = "CREATE TABLE log(kind TEXT UNIQUE)";
const INSERT: &str = "INSERT INTO log VALUES (?)";

impl Request {
    fn kind(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Rename => "rename",
        }
    }
}

#[cfg(feature = "rusqlite")]
mod sync {
    use super::*;
    use sole_writer::rusqlite::{
        Database, ManagedDatabase, SqliteMessage, SqliteStore, WriteError,
    };

    impl SqliteStore for Store {
        type App = Database;
        type Error = rusqlite::Error;
        fn migrate(&self, conn: &mut rusqlite::Connection) -> rusqlite::Result<()> {
            conn.execute_batch(SCHEMA)
        }
        fn attach(self, db: Database) -> Database {
            db
        }
    }

    impl SqliteMessage for Request {
        type Output = i64;
        type Error = WriteError;
        fn apply(
            self,
            tx: &mut rusqlite::Transaction<'_>,
            _: std::time::SystemTime,
        ) -> Result<i64, WriteError> {
            tx.execute(INSERT, [self.kind()])?;
            Ok(tx.last_insert_rowid())
        }
    }

    #[test]
    fn managed_messages_use_transactions_and_close_all_handles() {
        let dir = tempfile::tempdir().unwrap();
        let observer = Arc::new(Counter::default());
        let options = OpenOptions::new(dir.path().join("app.db"), 4).observer(observer.clone());
        let app = ManagedDatabase::new(options.clone(), Store).unwrap();
        let worker = app.handle();
        assert_eq!(app.send(Request::Create).unwrap(), 1);
        assert!(matches!(
            worker.send(Request::Create),
            Err(WriteError::Database(_))
        ));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert_eq!(
            runtime
                .block_on(worker.send_async(Request::Rename))
                .unwrap(),
            2
        );
        app.shutdown().unwrap();
        assert!(worker.is_closed());
        assert_eq!(observer.0.load(Ordering::Relaxed), 2);
        assert!(ManagedDatabase::new(options, Store).is_err());
    }
}

#[cfg(feature = "sqlx-sqlite")]
mod asynchronous {
    use super::*;
    use sole_writer::{Database, ManagedDatabase, SqliteMessage, SqliteStore, WriteError};

    impl SqliteStore for Store {
        type App = Database;
        async fn migrate(&self, conn: &mut sqlx::SqliteConnection) -> anyhow::Result<()> {
            sqlx::query(SCHEMA).execute(conn).await?;
            Ok(())
        }
        fn attach(self, db: Database) -> Database {
            db
        }
    }

    impl SqliteMessage for Request {
        type Output = i64;
        type Error = WriteError;
        fn apply(
            self,
            conn: &mut sqlx::SqliteConnection,
            _: time::OffsetDateTime,
        ) -> futures::future::BoxFuture<'_, Result<i64, WriteError>> {
            Box::pin(async move {
                Ok(sqlx::query(INSERT)
                    .bind(self.kind())
                    .execute(conn)
                    .await?
                    .last_insert_rowid())
            })
        }
    }

    #[tokio::test]
    async fn managed_messages_use_transactions_and_close_all_handles() {
        let dir = tempfile::tempdir().unwrap();
        let observer = Arc::new(Counter::default());
        let options = OpenOptions::new(dir.path().join("app.db"), 4).observer(observer.clone());
        let app = ManagedDatabase::new(options.clone(), Store).await.unwrap();
        let worker = app.handle();
        assert_eq!(app.send(Request::Create).await.unwrap(), 1);
        assert!(matches!(
            worker.send(Request::Create).await,
            Err(WriteError::Database(_))
        ));
        assert_eq!(worker.send(Request::Rename).await.unwrap(), 2);
        app.shutdown().await.unwrap();
        assert!(worker.mutations().is_closed());
        assert_eq!(observer.0.load(Ordering::Relaxed), 2);
        assert!(ManagedDatabase::new(options, Store).await.is_err());
    }

    #[tokio::test]
    async fn supervision_reports_writer_failure_before_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let app = ManagedDatabase::new(OpenOptions::new(dir.path().join("failure.db"), 4), Store)
            .await
            .unwrap();
        let worker = app.handle();
        let stop = tokio_util::sync::CancellationToken::new();
        let supervisor = tokio::spawn(app.run(stop.clone()));
        // End the transaction inside the closure so the writer's COMMIT fails.
        let result = worker
            .write(|conn, _| {
                Box::pin(async move {
                    sqlx::query("ROLLBACK").execute(conn).await?;
                    Ok::<_, WriteError>(())
                })
            })
            .await;
        assert!(matches!(result, Err(WriteError::OutcomeUnknown)));
        let err = tokio::time::timeout(std::time::Duration::from_secs(3), supervisor)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(
            err.to_string().contains("commit a write transaction"),
            "{err}"
        );
        assert!(!stop.is_cancelled());
        assert!(worker.mutations().is_closed());
    }
}
