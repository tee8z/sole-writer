use std::{ops::Deref, time::SystemTime};

use super::{
    writer::TryWriteClosure, QueueError, ShutdownError, SoleWriter, SpawnError, WriterHandle,
    WriterOptions,
};

/// Process a message on the sole writer thread. A resource can implement this
/// for several message types, each with its own reply and error type.
///
/// Return an error only after rolling back any partial changes. The core
/// reports the outcome to observers but cannot undo application mutations.
pub trait WriteHandler<M>: Send + 'static {
    type Output: Send + 'static;
    type Error: From<QueueError> + Send + 'static;

    fn handle(&mut self, message: M, now: SystemTime) -> Result<Self::Output, Self::Error>;
}

/// Owns a running writer. Clone its handle for producers and retain this
/// owner until graceful shutdown. Dropping it follows [`WriterHandle`] semantics.
///
/// ```
/// use sole_writer::{QueueError, TypedWriter, WriteHandler, WriterOptions};
/// use std::time::SystemTime;
///
/// struct Append(u64);
/// #[derive(Default)]
/// struct Log(Vec<u64>);
///
/// impl WriteHandler<Append> for Log {
///     type Output = usize;
///     type Error = QueueError;
///
///     fn handle(&mut self, Append(id): Append, _: SystemTime) -> Result<usize, QueueError> {
///         self.0.push(id);
///         Ok(self.0.len())
///     }
/// }
///
/// let writer = TypedWriter::new(Log::default(), WriterOptions::new(64))?;
/// let worker = writer.handle();
/// assert_eq!(writer.send(Append(1))?, 1);
/// assert_eq!(worker.send(Append(2))?, 2);
/// assert_eq!(writer.shutdown()?.0, [1, 2]);
/// # Ok::<_, Box<dyn std::error::Error>>(())
/// ```
pub struct TypedWriter<T> {
    writer: SoleWriter<T>,
    lifecycle: WriterHandle<T>,
}

impl<T: Send + 'static> TypedWriter<T> {
    /// Start one bounded FIFO for typed messages and closure writes.
    pub fn new(resource: T, options: WriterOptions) -> Result<Self, SpawnError> {
        let (writer, lifecycle) = SoleWriter::spawn(resource, options)?;
        Ok(Self { writer, lifecycle })
    }

    /// Clone a producer without transferring shutdown ownership.
    pub fn handle(&self) -> SoleWriter<T> {
        self.writer.clone()
    }

    /// Drain admitted messages and return the resource.
    pub fn shutdown(self) -> Result<T, ShutdownError> {
        self.lifecycle.shutdown()
    }
}

impl<T> Deref for TypedWriter<T> {
    type Target = SoleWriter<T>;
    fn deref(&self) -> &Self::Target {
        &self.writer
    }
}

impl<T: Send + 'static> SoleWriter<T> {
    /// Submit one typed message and block for its reply.
    pub fn send<M: Send + 'static>(&self, message: M) -> Result<T::Output, T::Error>
    where
        T: WriteHandler<M>,
    {
        self.try_write_at(move |resource, now| resource.handle(message, now))
    }

    /// Admit on first poll. As with [`Self::write_async`], use the runtime's
    /// timeout if needed. Cancellation after admission leaves the write running.
    pub async fn send_async<M: Send + 'static>(&self, message: M) -> Result<T::Output, T::Error>
    where
        T: WriteHandler<M>,
    {
        self.send_task_async(|respond_to| TryWriteClosure {
            apply: move |resource: &mut T, now| resource.handle(message, now),
            respond_to,
        })?
        .await?
    }
}
