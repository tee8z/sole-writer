use std::{marker::PhantomData, ops::Deref, path::Path, sync::Arc};

use uuid::Uuid;

use super::{
    open_simple, ApplyError, BoxError, DurableCodec, DurableError, DurableExecutor, DurableHandle,
    DurableOpenError, EntryMeta, Producer, Receipt, ReceiptReadError, ReceiptReader, SubmitError,
};
use crate::{ShutdownError, SoleWriter, WriteContext, WriteOutcome, WriterOptions};

/// Typed durable storage. Only the writer owns the mutable handler. Producers
/// and recovery use an independent read view for receipt lookups.
///
/// Keep the queue name and wire encoding stable across upgrades. A retried
/// ID must encode to exactly the same bytes or submission reports a conflict.
pub trait DurableHandler: Send + 'static {
    type Message: Send + Sync + 'static;
    const QUEUE: &'static str;

    fn encode(message: &Self::Message) -> Result<Vec<u8>, BoxError>;
    fn decode(payload: &[u8]) -> Result<Self::Message, BoxError>;

    /// Return a live read view, e.g. a closure capturing a cloned read pool.
    /// It must see committed receipts even after restart.
    fn receipt_reader(&self) -> impl ReceiptReader;

    /// Commit the change and its receipt (including the payload hash) atomically.
    /// Return a retryable error only after rolling back completely.
    fn apply(&mut self, meta: EntryMeta<'_>, message: &Self::Message) -> Result<(), ApplyError>;

    /// Persist a rejection receipt after all retryable attempts rolled back.
    fn reject(&mut self, meta: EntryMeta<'_>, code: &'static str) -> Result<(), ApplyError>;
}

impl<F> ReceiptReader for F
where
    F: Fn(Uuid, &str) -> Result<Option<(Vec<u8>, Receipt)>, ReceiptReadError>
        + Send
        + Sync
        + 'static,
{
    fn receipt(
        &self,
        id: Uuid,
        queue: &str,
    ) -> Result<Option<(Vec<u8>, Receipt)>, ReceiptReadError> {
        self(id, queue)
    }
}

struct Adapter<H>(PhantomData<fn() -> H>);

impl<H: DurableHandler> DurableCodec for Adapter<H> {
    type Operation = H::Message;
    fn queue(&self) -> &'static str {
        H::QUEUE
    }
    fn decode(&self, payload: &[u8]) -> Result<Box<Self::Operation>, BoxError> {
        H::decode(payload).map(Box::new)
    }
}

fn finish<H>(
    cx: &mut WriteContext<'_, H>,
    result: Result<(), ApplyError>,
) -> Result<(), ApplyError> {
    cx.finish(match &result {
        Ok(()) => WriteOutcome::Committed,
        Err(ApplyError::Retryable(_)) => WriteOutcome::RolledBack,
        Err(ApplyError::Fatal(_)) => WriteOutcome::Failed,
    });
    result
}

impl<H: DurableHandler> DurableExecutor<H, H::Message> for Adapter<H> {
    fn apply(
        &self,
        cx: &mut WriteContext<'_, H>,
        meta: EntryMeta<'_>,
        message: &H::Message,
    ) -> Result<(), ApplyError> {
        let result = cx.resource().apply(meta, message);
        // A retry stays in this admission. Only a terminal apply or the
        // subsequent rejection can finish its active guard and duration.
        if matches!(result, Err(ApplyError::Retryable(_))) {
            return result;
        }
        finish(cx, result)
    }
    fn reject(
        &self,
        cx: &mut WriteContext<'_, H>,
        meta: EntryMeta<'_>,
        code: &'static str,
    ) -> Result<(), ApplyError> {
        let result = cx.resource().reject(meta, code);
        finish(cx, result)
    }
}

/// Cloneable access to durable submissions and ordinary writes on one FIFO.
pub struct TypedProducer<H> {
    writer: SoleWriter<H>,
    producer: Producer,
}

impl<H> Clone for TypedProducer<H> {
    fn clone(&self) -> Self {
        Self {
            writer: self.writer.clone(),
            producer: self.producer.clone(),
        }
    }
}

impl<H: DurableHandler> TypedProducer<H> {
    /// Encode and submit to the journal. A queued receipt is not final.
    pub fn submit(&self, id: Uuid, message: H::Message) -> Result<Receipt, SubmitError> {
        let bytes = H::encode(&message).map_err(|_| SubmitError::Invalid)?;
        self.producer.submit(id, bytes)
    }

    /// Read the latest queued or committed receipt.
    pub fn status(&self, id: Uuid) -> Result<Option<Receipt>, DurableError> {
        self.producer.status(id)
    }

    /// Ordinary writes share the FIFO but bypass the journal.
    pub fn ordinary(&self) -> &SoleWriter<H> {
        &self.writer
    }
}

/// Owns the writer and journal appender. Use [`Self::shutdown`] for graceful drain.
pub struct DurableWriter<H> {
    handle: TypedProducer<H>,
    lifecycle: DurableHandle<H>,
}

impl<H: DurableHandler> DurableWriter<H> {
    /// Recover pending messages and start accepting new writes.
    pub fn new(
        base_path: impl AsRef<Path>,
        handler: H,
        options: WriterOptions,
    ) -> Result<Self, DurableOpenError> {
        let reader = Arc::new(handler.receipt_reader());
        let adapter = Arc::new(Adapter::<H>(PhantomData));
        let (writer, producer, lifecycle) = open_simple(
            base_path.as_ref(),
            handler,
            options,
            reader,
            adapter.clone(),
            adapter,
        )?;
        Ok(Self {
            handle: TypedProducer { writer, producer },
            lifecycle,
        })
    }

    /// Clone a producer for a worker.
    pub fn handle(&self) -> TypedProducer<H> {
        self.handle.clone()
    }

    /// Drain the queue, compact the journal and return the owned handler.
    pub fn shutdown(self) -> Result<H, ShutdownError> {
        self.lifecycle.shutdown()
    }
}

impl<H> Deref for DurableWriter<H> {
    type Target = TypedProducer<H>;
    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}
