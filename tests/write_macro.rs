//! Integration tests for `#[sole_writer::write(...)]`.
#![cfg(all(feature = "sqlx-sqlite", feature = "macros"))]

use std::sync::Arc;
use std::time::Duration;

use sole_writer::{Database, NoopObserver, OpenOptions, WriteError, Writer};
use sqlx::{sqlite::SqliteRow, FromRow, Row, SqliteConnection, SqlitePool};
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

// --- Pure SQL stores (zero sole-writer imports) ---

#[derive(Debug, Clone, PartialEq, Eq)]
struct Item {
    id: i64,
    label: String,
    priority: i64,
    notes: Option<String>,
    created_at: i64,
}

impl<'r> FromRow<'r, SqliteRow> for Item {
    fn from_row(row: &'r SqliteRow) -> Result<Self, sqlx::Error> {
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
    idempotency_key: String,
    label: String,
    priority: i64,
    notes: Option<String>,
}

#[derive(Clone, Default)]
struct ItemStore;

#[derive(Clone, Default)]
struct AuditStore;

#[derive(Debug, thiserror::Error)]
enum ItemError {
    #[error("item not found")]
    NotFound,
    #[error("item already exists")]
    Duplicate,
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
}

impl ItemStore {
    async fn list(&self, pool: &SqlitePool) -> Result<Vec<Item>, sqlx::Error> {
        sqlx::query_as("SELECT id, label, priority, notes, created_at FROM items ORDER BY id")
            .fetch_all(pool)
            .await
    }

    async fn create(
        &self,
        conn: &mut SqliteConnection,
        item: &NewItem,
        now: OffsetDateTime,
    ) -> Result<Item, ItemError> {
        if let Some(existing) = sqlx::query_as::<_, Item>(
            "SELECT id, label, priority, notes, created_at \
             FROM items WHERE idempotency_key = ?",
        )
        .bind(&item.idempotency_key)
        .fetch_optional(&mut *conn)
        .await?
        {
            return Ok(existing);
        }
        let taken: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM items WHERE label = ?)")
            .bind(&item.label)
            .fetch_one(&mut *conn)
            .await?;
        if taken {
            return Err(ItemError::Duplicate);
        }
        sqlx::query_as(
            "INSERT INTO items(idempotency_key, label, priority, notes, created_at) \
             VALUES (?, ?, ?, ?, ?) \
             RETURNING id, label, priority, notes, created_at",
        )
        .bind(&item.idempotency_key)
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
        conn: &mut SqliteConnection,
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

impl AuditStore {
    async fn record(
        &self,
        conn: &mut SqliteConnection,
        item_id: i64,
        action: &str,
        now: OffsetDateTime,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("INSERT INTO audit(item_id, action, at) VALUES (?, ?, ?)")
            .bind(item_id)
            .bind(action)
            .bind(now.unix_timestamp())
            .execute(&mut *conn)
            .await?;
        Ok(())
    }

    async fn count(&self, pool: &SqlitePool) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT count(*) FROM audit")
            .fetch_one(pool)
            .await
    }
}

// --- Application DB wiring (`src/db.rs`) ---

#[derive(Debug, thiserror::Error)]
enum DbError {
    #[error(transparent)]
    Item(#[from] ItemError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error(transparent)]
    Write(#[from] WriteError),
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

    async fn list_items(&self) -> Result<Vec<Item>, sqlx::Error> {
        self.items.list(self.db.readers()).await
    }

    /// Full-object idempotent write using `#[sole_writer::write(conn, now)]`.
    #[sole_writer::write(conn, now)]
    async fn create_item(&self, item: NewItem) -> Result<Item, DbError> {
        self.items.create(conn, &item, now).await
    }

    /// Single-field write using `#[sole_writer::write(conn)]`.
    #[sole_writer::write(conn)]
    async fn rename_item(&self, id: i64, label: String) -> Result<(), DbError> {
        self.items.rename(conn, id, &label).await
    }

    /// Multi-store atomic transaction: both `self.items` and `self.audit` are auto-hoisted.
    #[sole_writer::write(conn, now)]
    async fn create_and_audit(&self, item: NewItem) -> Result<Item, DbError> {
        let created = self.items.create(conn, &item, now).await?;
        self.audit.record(conn, created.id, "created", now).await?;
        Ok(created)
    }

    /// Multi-store transaction that fails after the first write: must roll back completely.
    #[sole_writer::write(conn, now)]
    async fn create_then_fail(&self, item: NewItem) -> Result<Item, DbError> {
        let created = self.items.create(conn, &item, now).await?;
        self.audit.record(conn, created.id, "pending", now).await?;
        Err(DbError::Item(ItemError::NotFound))
    }
}

/// Custom field name (`db = self.writer`).
struct CustomFieldDb {
    writer: Database,
    items: ItemStore,
}

impl CustomFieldDb {
    #[sole_writer::write(db = self.writer, conn, now)]
    async fn create(&self, item: NewItem) -> Result<Item, DbError> {
        self.items.create(conn, &item, now).await
    }
}

/// Free function using `#[sole_writer::write(db = db, conn)]`.
#[sole_writer::write(db = db, conn)]
async fn rename_free(
    db: &Database,
    items: ItemStore,
    id: i64,
    label: String,
) -> Result<(), DbError> {
    items.rename(conn, id, &label).await
}

async fn setup() -> (TempDir, Database, Writer) {
    let tmp = TempDir::new().unwrap();
    let (db, writer) = Database::open(
        OpenOptions::new(tmp.path().join("macro.db"), 4),
        async |conn| {
            sqlx::query(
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
            .execute(&mut *conn)
            .await?;
            Ok(())
        },
        Arc::new(NoopObserver),
    )
    .await
    .unwrap();
    (tmp, db, writer)
}

async fn close(writer: Writer) {
    let stop = CancellationToken::new();
    stop.cancel();
    timeout(Duration::from_secs(30), writer.run(stop))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn attribute_macro_handles_objects_single_fields_idempotency_and_rollback() {
    let (_tmp, db, writer) = setup().await;
    let app = AppDb::new(db.clone(), ItemStore, AuditStore);

    let first = NewItem {
        idempotency_key: "req-1".into(),
        label: "hull-1".into(),
        priority: 1,
        notes: Some("drydock".into()),
    };
    let created = app.create_item(first.clone()).await.unwrap();
    assert_eq!(created.label, "hull-1");
    assert_eq!(created.priority, 1);

    // Idempotent retry with the same key returns the exact same item without duplicating.
    let retried = app.create_item(first).await.unwrap();
    assert_eq!(retried, created);

    // Different key with duplicate label returns ItemError::Duplicate.
    let dup = app
        .create_item(NewItem {
            idempotency_key: "req-2".into(),
            label: "hull-1".into(),
            priority: 2,
            notes: None,
        })
        .await;
    assert!(matches!(dup, Err(DbError::Item(ItemError::Duplicate))));

    // Single-field rename via #[sole_writer::write(conn)].
    app.rename_item(created.id, "hull-1a".into()).await.unwrap();

    // Multi-store atomic transaction commits both items + audit.
    let second = app
        .create_and_audit(NewItem {
            idempotency_key: "req-3".into(),
            label: "hull-2".into(),
            priority: 2,
            notes: None,
        })
        .await
        .unwrap();
    assert_eq!(app.audit.count(db.readers()).await.unwrap(), 1);

    // Multi-store failure rolls back BOTH items and audit rows.
    let rolled_back = app
        .create_then_fail(NewItem {
            idempotency_key: "req-4".into(),
            label: "hull-3".into(),
            priority: 3,
            notes: None,
        })
        .await;
    assert!(matches!(
        rolled_back,
        Err(DbError::Item(ItemError::NotFound))
    ));
    assert_eq!(app.list_items().await.unwrap().len(), 2);
    assert_eq!(app.audit.count(db.readers()).await.unwrap(), 1);

    // Custom `db = self.writer` field and free function target both work cleanly.
    let custom = CustomFieldDb {
        writer: db.clone(),
        items: ItemStore,
    };
    let third = custom
        .create(NewItem {
            idempotency_key: "req-5".into(),
            label: "hull-3".into(),
            priority: 3,
            notes: None,
        })
        .await
        .unwrap();
    rename_free(&db, ItemStore, second.id, "hull-2a".into())
        .await
        .unwrap();

    let all = app.list_items().await.unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(all[0].label, "hull-1a");
    assert_eq!(all[1].label, "hull-2a");
    assert_eq!(all[2].id, third.id);

    close(writer).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn attribute_macro_respects_pinned_clock_and_full_queue_backpressure() {
    let (_tmp, db, writer) = setup().await;
    let pinned = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
    db.mutations().clock().pin(Some(pinned));

    let app = AppDb::new(db.clone(), ItemStore, AuditStore);
    let created = app
        .create_item(NewItem {
            idempotency_key: "clock-1".into(),
            label: "clocked".into(),
            priority: 1,
            notes: None,
        })
        .await
        .unwrap();
    assert_eq!(created.created_at, 1_800_000_000);

    let _full = db.mutations().fill_queue().await;
    let rejected = app.rename_item(created.id, "blocked".into()).await;
    assert!(matches!(
        rejected,
        Err(DbError::Write(WriteError::Unavailable))
    ));
    drop(_full);

    close(writer).await;
}
