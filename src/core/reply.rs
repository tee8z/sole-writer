//! Zero-dependency oneshot reply channel supporting both blocking waits and `Future` polling.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Condvar, Mutex},
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use super::QueueError;

/// Failure returned by [`ReplyReceiver::recv`] or [`ReplyReceiver::recv_timeout`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvError {
    /// The [`ReplySender`] was dropped before sending a value (or the value was already taken).
    Closed,
    /// The timeout elapsed before a value arrived.
    Timeout,
}

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("reply channel closed"),
            Self::Timeout => f.write_str("reply channel timed out"),
        }
    }
}

impl std::error::Error for RecvError {}

struct ReplyState<V> {
    value: Option<V>,
    sender_closed: bool,
    receiver_dropped: bool,
    waker: Option<Waker>,
}

struct ReplyInner<V> {
    state: Mutex<ReplyState<V>>,
    cvar: Condvar,
}

/// Sending half of a single-value reply channel created by [`reply_channel`].
pub struct ReplySender<V> {
    inner: Arc<ReplyInner<V>>,
    sent: bool,
}

/// Receiving half of a single-value reply channel created by [`reply_channel`].
///
/// Supports both blocking [`Self::recv`] / [`Self::recv_timeout`] and async polling via
/// [`Future`].
pub struct ReplyReceiver<V> {
    inner: Arc<ReplyInner<V>>,
}

/// Create a pure-`std` oneshot reply channel usable from both blocking threads and async tasks.
pub fn reply_channel<V>() -> (ReplySender<V>, ReplyReceiver<V>) {
    let inner = Arc::new(ReplyInner {
        state: Mutex::new(ReplyState {
            value: None,
            sender_closed: false,
            receiver_dropped: false,
            waker: None,
        }),
        cvar: Condvar::new(),
    });
    (
        ReplySender {
            inner: Arc::clone(&inner),
            sent: false,
        },
        ReplyReceiver { inner },
    )
}

impl<V> ReplySender<V> {
    /// Deliver `value` to the paired [`ReplyReceiver`].
    ///
    /// Returns `Err(value)` if the receiver was already dropped, allowing callers to detect
    /// [`crate::WriteOutcome::ReplyLost`] accurately.
    pub fn send(mut self, value: V) -> Result<(), V> {
        self.sent = true;
        let waker = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.receiver_dropped {
                state.sender_closed = true;
                return Err(value);
            }
            state.value = Some(value);
            state.sender_closed = true;
            self.inner.cvar.notify_all();
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    /// Returns `true` if the paired [`ReplyReceiver`] has already been dropped.
    pub fn is_closed(&self) -> bool {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .receiver_dropped
    }
}

/// Handle allowing [`super::queue::Queue::abort`] to wake an active test hold without waiting
/// for the caller's [`ReplySender`] to be sent or dropped.
#[cfg(any(test, feature = "test-support"))]
pub(crate) struct HoldCancel(Arc<ReplyInner<()>>);

#[cfg(any(test, feature = "test-support"))]
impl HoldCancel {
    pub(crate) fn cancel(&self) {
        let waker = {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            state.sender_closed = true;
            self.0.cvar.notify_all();
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<V> Drop for ReplySender<V> {
    fn drop(&mut self) {
        if self.sent {
            return;
        }
        let waker = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.sender_closed = true;
            self.inner.cvar.notify_all();
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<V> fmt::Debug for ReplySender<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplySender")
            .field("sent", &self.sent)
            .finish_non_exhaustive()
    }
}

impl<V> ReplyReceiver<V> {
    /// Block the current thread until a value arrives or the [`ReplySender`] is dropped.
    pub fn recv(&self) -> Result<V, RecvError> {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(value) = state.value.take() {
                return Ok(value);
            }
            if state.sender_closed {
                return Err(RecvError::Closed);
            }
            state = self
                .inner
                .cvar
                .wait(state)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Block the current thread up to `timeout` waiting for a value or sender closure.
    ///
    /// Uses a deadline loop so spurious `Condvar` wakeups never cause premature timeouts.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<V, RecvError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(value) = state.value.take() {
                return Ok(value);
            }
            if state.sender_closed {
                return Err(RecvError::Closed);
            }
            let Some(deadline) = deadline else {
                state = self
                    .inner
                    .cvar
                    .wait(state)
                    .unwrap_or_else(|e| e.into_inner());
                continue;
            };
            let Some(remaining) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Err(RecvError::Timeout);
            };
            let (guard, _) = self
                .inner
                .cvar
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner());
            state = guard;
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ReplyReceiver<()> {
    pub(crate) fn hold_cancel(&self) -> HoldCancel {
        HoldCancel(Arc::clone(&self.inner))
    }
}

impl<V> Future for ReplyReceiver<V> {
    type Output = Result<V, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let old_waker = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(value) = state.value.take() {
                return Poll::Ready(Ok(value));
            }
            if state.sender_closed {
                return Poll::Ready(Err(RecvError::Closed));
            }
            state.waker.replace(cx.waker().clone())
        };
        drop(old_waker);
        Poll::Pending
    }
}

impl<V> Drop for ReplyReceiver<V> {
    fn drop(&mut self) {
        let dropped = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.receiver_dropped = true;
            (state.waker.take(), state.value.take())
        };
        drop(dropped);
    }
}

impl<V> fmt::Debug for ReplyReceiver<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyReceiver").finish_non_exhaustive()
    }
}

/// Zero-dependency [`Future`] resolving to an admitted command's reply.
///
/// Resolves to `Err(QueueError::OutcomeUnknown)` if the writer drops the reply channel without
/// sending a response (for example on panic, fatal error, or handle abort). Dropping a pending
/// `WriteFuture` does not cancel the admitted write; the writer still runs it to completion and
/// reports [`crate::WriteOutcome::ReplyLost`].
pub struct WriteFuture<V> {
    rx: ReplyReceiver<V>,
}

impl<V> WriteFuture<V> {
    pub(crate) fn new(rx: ReplyReceiver<V>) -> Self {
        Self { rx }
    }
}

impl<V> From<ReplyReceiver<V>> for WriteFuture<V> {
    fn from(rx: ReplyReceiver<V>) -> Self {
        Self { rx }
    }
}

impl<V> Future for WriteFuture<V> {
    type Output = Result<V, QueueError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(&mut self.rx).poll(cx) {
            Poll::Ready(Ok(value)) => Poll::Ready(Ok(value)),
            Poll::Ready(Err(_)) => Poll::Ready(Err(QueueError::OutcomeUnknown)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<V> fmt::Debug for WriteFuture<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteFuture").finish_non_exhaustive()
    }
}
