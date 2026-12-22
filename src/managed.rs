use std::future::Future;
use std::ops::Deref;

use anyhow::Result;
use futures::future::BoxFuture;
use sqlx::SqliteConnection;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use crate::{Database, OpenOptions, WriteError, Writer};

/// Application startup for SQLx. Keep migration logic next to the facade.
/// Return the database itself from `attach` for a message-only API.
pub trait SqliteStore {
    type App;

    fn migrate(&self, conn: &mut SqliteConnection) -> impl Future<Output = Result<()>>;

    fn attach(self, db: Database) -> Self::App;
}

/// A typed request executed inside the database's write transaction.
pub trait SqliteMessage: Send + 'static {
    type Output: Send + 'static;
    type Error: From<WriteError> + Send + 'static;

    fn apply(
        self,
        conn: &mut SqliteConnection,
        now: OffsetDateTime,
    ) -> BoxFuture<'_, Result<Self::Output, Self::Error>>;
}

impl Database {
    /// Route any request implementing [`SqliteMessage`] through the same FIFO.
    pub async fn send<M: SqliteMessage>(&self, message: M) -> Result<M::Output, M::Error> {
        self.write(move |conn, now| message.apply(conn, now)).await
    }
}

/// A facade and its running writer. Call [`Self::shutdown`] to drain before exit.
/// Dropping this owner aborts the writer, just like dropping [`Writer`].
pub struct ManagedDatabase<A> {
    app: A,
    writer: Writer,
}

impl<A> ManagedDatabase<A> {
    /// Migrate, start the writer and attach the application facade.
    pub async fn new(options: OpenOptions, store: impl SqliteStore<App = A>) -> Result<Self> {
        let observer = options.observer.clone();
        let (db, writer) =
            Database::open(options, async |conn| store.migrate(conn).await, observer).await?;
        Ok(Self {
            app: store.attach(db),
            writer,
        })
    }

    /// Start with crash recovery using a persistent queue codec.
    #[cfg(feature = "durable")]
    pub async fn new_durable(
        options: OpenOptions,
        store: impl SqliteStore<App = A>,
        codec: impl crate::durable::MessageCodec,
    ) -> Result<Self> {
        let observer = options.observer.clone();
        let (db, writer) = Database::open_durable(
            options,
            async |conn| store.migrate(conn).await,
            observer,
            std::sync::Arc::new(codec),
        )
        .await?;
        Ok(Self {
            app: store.attach(db),
            writer,
        })
    }

    /// Clone the facade for a worker.
    pub fn handle(&self) -> A
    where
        A: Clone,
    {
        self.app.clone()
    }

    /// Supervise the writer until cancellation or early failure.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        drop(self.app);
        self.writer.run(shutdown).await
    }

    /// Close admission and drain all accepted writes.
    pub async fn shutdown(self) -> Result<()> {
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        self.run(shutdown).await
    }
}

impl<A> Deref for ManagedDatabase<A> {
    type Target = A;
    fn deref(&self) -> &A {
        &self.app
    }
}
