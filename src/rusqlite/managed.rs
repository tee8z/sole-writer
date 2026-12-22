use std::{ops::Deref, time::SystemTime};

use ::rusqlite::{Connection, Transaction};

use super::{Database, OpenError, ShutdownError, WriteError, Writer};
use crate::OpenOptions;

/// Application startup for rusqlite. Return the database itself from
/// `attach` if the application uses only typed messages.
pub trait SqliteStore {
    type App;
    type Error: Into<Box<dyn std::error::Error + Send + Sync>>;

    fn migrate(&self, conn: &mut Connection) -> Result<(), Self::Error>;
    fn attach(self, db: Database) -> Self::App;
}

/// A typed request executed inside a rusqlite write transaction.
pub trait SqliteMessage: Send + 'static {
    type Output: Send + 'static;
    type Error: From<WriteError> + Send + 'static;

    fn apply(self, tx: &mut Transaction<'_>, now: SystemTime) -> Result<Self::Output, Self::Error>;
}

impl Database {
    /// Run a typed message and wait for its reply.
    pub fn send<M: SqliteMessage>(&self, message: M) -> Result<M::Output, M::Error> {
        self.write(move |tx, now| message.apply(tx, now))
    }

    /// Run a typed message without blocking the caller's executor.
    pub async fn send_async<M: SqliteMessage>(&self, message: M) -> Result<M::Output, M::Error> {
        self.write_async(move |tx, now| message.apply(tx, now))
            .await
    }
}

/// A facade and its writer thread. Call [`Self::shutdown`] before exit.
pub struct ManagedDatabase<A> {
    app: A,
    writer: Writer,
}

impl<A> ManagedDatabase<A> {
    /// Migrate, start the writer and attach the facade.
    pub fn new(options: OpenOptions, store: impl SqliteStore<App = A>) -> Result<Self, OpenError> {
        let observer = options.observer.clone();
        let (db, writer) = Database::open(options, |conn| store.migrate(conn), observer)?;
        Ok(Self {
            app: store.attach(db),
            writer,
        })
    }

    /// Start with crash recovery using a persistent queue codec.
    #[cfg(feature = "durable")]
    pub fn new_durable(
        options: OpenOptions,
        store: impl SqliteStore<App = A>,
        codec: impl super::durable::MessageCodec,
    ) -> Result<Self, OpenError> {
        let observer = options.observer.clone();
        let (db, writer) = Database::open_durable(
            options,
            |conn| store.migrate(conn),
            observer,
            std::sync::Arc::new(codec),
        )?;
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

    /// Drain the queue and close readers. Release checked-out readers first.
    pub fn shutdown(self) -> Result<(), ShutdownError> {
        drop(self.app);
        self.writer.shutdown()
    }
}

impl<A> Deref for ManagedDatabase<A> {
    type Target = A;
    fn deref(&self) -> &A {
        &self.app
    }
}
