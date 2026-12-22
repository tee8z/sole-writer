//! Bounded FIFO queue shared between [`super::SoleWriter`] handles, the writer thread, and
//! [`super::WriterHandle`].

use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Condvar, Mutex,
    },
    time::Instant,
};

#[cfg(any(test, feature = "test-support"))]
use std::fmt;

use crate::{WriteOutcome, WriterObserver};

#[cfg(any(test, feature = "test-support"))]
use super::reply::HoldCancel;
use super::{
    reply::{reply_channel, ReplyReceiver, ReplySender},
    writer::QueueTask,
    QueueError,
};

/// Keeps [`WriterObserver`]'s active-write count balanced even when an admitted item is dropped
/// before finishing or when a command panics.
pub(crate) struct ActiveGuard(Arc<dyn WriterObserver>);

impl ActiveGuard {
    pub(crate) fn new(observer: &Arc<dyn WriterObserver>) -> Self {
        observer.on_admitted();
        Self(Arc::clone(observer))
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.on_active_done();
    }
}

/// An admitted command waiting in the FIFO queue.
pub(crate) struct Admitted<T> {
    pub(crate) command: Box<dyn QueueTask<T>>,
    /// Fired when the writer pops this command and begins executing it.
    pub(crate) started: Option<ReplySender<()>>,
    /// Timestamp recorded at admission so duration telemetry includes queue wait.
    pub(crate) admitted_at: Instant,
    /// Counts the command as active until `WriteContext::finish` / `drop_active` or drop.
    pub(crate) active: ActiveGuard,
}

pub(crate) struct QueueState<T> {
    pub(crate) capacity: usize,
    pub(crate) reserved: usize,
    pub(crate) permits: usize,
    pub(crate) senders: usize,
    pub(crate) closed: bool,
    pub(crate) aborted: bool,
    pub(crate) writer_alive: bool,
    pub(crate) queue: VecDeque<Admitted<T>>,
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) hold_cancels: Vec<HoldCancel>,
}

impl<T> QueueState<T> {
    fn occupied(&self) -> usize {
        self.queue.len() + self.reserved + self.permits
    }
}

pub(crate) struct Queue<T> {
    pub(crate) state: Mutex<QueueState<T>>,
    pub(crate) cvar: Condvar,
    /// Monotonic lock-free mirror of `state.closed || !state.writer_alive`.
    closed_flag: AtomicBool,
}

pub(crate) enum NextItem<T> {
    Item(Admitted<T>),
    DrainComplete,
    Aborted,
}

impl<T> Queue<T> {
    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(QueueState {
                capacity,
                reserved: 0,
                permits: 0,
                senders: 1,
                closed: false,
                aborted: false,
                writer_alive: true,
                queue: VecDeque::with_capacity(capacity.min(1024)),
                #[cfg(any(test, feature = "test-support"))]
                hold_cancels: Vec::new(),
            }),
            cvar: Condvar::new(),
            closed_flag: AtomicBool::new(false),
        })
    }

    pub(crate) fn add_sender(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.senders += 1;
    }

    pub(crate) fn remove_sender(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.senders = state.senders.saturating_sub(1);
        if state.senders == 0 {
            self.cvar.notify_all();
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::Acquire)
    }

    pub(crate) fn is_aborted(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).aborted
    }

    #[cfg(any(test, feature = "test-support"))]
    #[allow(dead_code)]
    pub(crate) fn capacity(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .capacity
    }

    /// Reserve one capacity slot in the bounded queue without yet providing a command.
    ///
    /// The returned [`QueuePermit`] counts against `capacity` until consumed by
    /// [`QueuePermit::send`] or released on [`Drop`].
    #[allow(dead_code)]
    pub(crate) fn try_reserve_permit(self: &Arc<Self>) -> Option<QueuePermit<T>> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed || !state.writer_alive || state.occupied() >= state.capacity {
            return None;
        }
        state.permits += 1;
        Some(QueuePermit {
            queue: Some(Arc::clone(self)),
        })
    }

    /// Atomically reserve capacity, construct the observer guard outside the lock, and enqueue
    /// `command`.
    pub(crate) fn admit(
        self: &Arc<Self>,
        command: Box<dyn QueueTask<T>>,
        observer: &Arc<dyn WriterObserver>,
        track_started: bool,
    ) -> Result<Option<ReplyReceiver<()>>, QueueError> {
        let Some(mut permit) = self.try_reserve_permit() else {
            observer.on_outcome(WriteOutcome::Rejected);
            return Err(QueueError::Unavailable);
        };
        let admitted_at = Instant::now();
        let (started_tx, started_rx) = if track_started {
            let (tx, rx) = reply_channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        // Invoke observer callback outside `Mutex<QueueState>`; if it panics, `permit`'s Drop
        // releases the reserved slot and wakes any shutdown waiter.
        let active = ActiveGuard::new(observer);
        let queue = permit.queue.take().expect("permit active");
        let rejected = {
            let mut state = queue.state.lock().unwrap_or_else(|e| e.into_inner());
            state.permits = state.permits.saturating_sub(1);
            if state.aborted || !state.writer_alive {
                queue.cvar.notify_all();
                Some((command, active))
            } else {
                state.queue.push_back(Admitted {
                    command,
                    started: started_tx,
                    admitted_at,
                    active,
                });
                queue.cvar.notify_one();
                None
            }
        };
        if let Some((command, active)) = rejected {
            drop(command);
            drop(active);
            observer.on_outcome(WriteOutcome::Rejected);
            return Err(QueueError::Unavailable);
        }

        Ok(started_rx)
    }

    /// Block the writer thread until the next command arrives, graceful drain completes, or the
    /// queue is aborted.
    pub(crate) fn next_item(&self) -> NextItem<T> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if state.aborted {
                return NextItem::Aborted;
            }
            if let Some(item) = state.queue.pop_front() {
                return NextItem::Item(item);
            }
            if (state.closed || state.senders == 0) && state.permits == 0 {
                return NextItem::DrainComplete;
            }
            state = self.cvar.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Mark the writer dead and closed, dropping any unstarted queued items outside the lock so
    /// every waiting caller wakes immediately with [`QueueError::OutcomeUnknown`].
    pub(crate) fn mark_writer_exited(&self) {
        let dropped = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.writer_alive = false;
            state.closed = true;
            self.closed_flag.store(true, Ordering::Release);
            self.cvar.notify_all();
            std::mem::take(&mut state.queue)
        };
        drop(dropped);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn register_hold_cancel(&self, cancel: HoldCancel) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.hold_cancels.push(cancel);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn reserve_remaining(self: &Arc<Self>) -> FullQueue
    where
        T: Send + 'static,
    {
        let count = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let occupied = state.occupied();
            let free = state.capacity.saturating_sub(occupied);
            state.reserved += free;
            free
        };
        FullQueue {
            queue: Arc::clone(self) as Arc<dyn QueueReservation>,
            count,
        }
    }
}

/// Pre-reserved capacity slot in a [`Queue`] shared with normal admissions.
///
/// Consuming the permit via [`Self::send`] enqueues the command even if admission closed after
/// reservation (unless the writer was aborted or already exited). Dropping an unused permit
/// releases the slot back to the queue.
#[allow(dead_code)]
pub(crate) struct QueuePermit<T> {
    queue: Option<Arc<Queue<T>>>,
}

impl<T> QueuePermit<T> {
    #[allow(dead_code)]
    pub(crate) fn send(
        mut self,
        command: Box<dyn QueueTask<T>>,
        observer: &Arc<dyn WriterObserver>,
    ) {
        if self.queue.is_none() {
            return;
        }
        let admitted_at = Instant::now();
        // Construct `ActiveGuard` outside the lock so user observer code never runs under
        // `Mutex<QueueState>`, and a panic still runs `Drop for QueuePermit`.
        let active = ActiveGuard::new(observer);
        let Some(queue) = self.queue.take() else {
            return;
        };
        let rejected = {
            let mut state = queue.state.lock().unwrap_or_else(|e| e.into_inner());
            state.permits = state.permits.saturating_sub(1);
            if state.aborted || !state.writer_alive {
                queue.cvar.notify_all();
                Some((command, active))
            } else {
                state.queue.push_back(Admitted {
                    command,
                    started: None,
                    admitted_at,
                    active,
                });
                queue.cvar.notify_one();
                None
            }
        };
        drop(rejected);
    }
}

impl<T> Drop for QueuePermit<T> {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.take() {
            let mut state = queue.state.lock().unwrap_or_else(|e| e.into_inner());
            state.permits = state.permits.saturating_sub(1);
            queue.cvar.notify_all();
        }
    }
}

/// Type-erased lifecycle control used by [`super::WriterHandle<Out>`] so it does not depend on `T`.
pub(crate) trait QueueControl: Send + Sync {
    fn close_admission(&self);
    fn abort(&self);
}

impl<T: Send + 'static> QueueControl for Queue<T> {
    fn close_admission(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
        self.closed_flag.store(true, Ordering::Release);
        self.cvar.notify_all();
    }

    fn abort(&self) {
        #[cfg(any(test, feature = "test-support"))]
        let (dropped, cancels) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            state.aborted = true;
            self.closed_flag.store(true, Ordering::Release);
            self.cvar.notify_all();
            (
                std::mem::take(&mut state.queue),
                std::mem::take(&mut state.hold_cancels),
            )
        };
        #[cfg(not(any(test, feature = "test-support")))]
        let dropped = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            state.aborted = true;
            self.closed_flag.store(true, Ordering::Release);
            self.cvar.notify_all();
            std::mem::take(&mut state.queue)
        };
        #[cfg(any(test, feature = "test-support"))]
        for cancel in cancels {
            cancel.cancel();
        }
        drop(dropped);
    }
}

#[cfg(any(test, feature = "test-support"))]
trait QueueReservation: Send + Sync {
    fn release_slots(&self, count: usize);
}

#[cfg(any(test, feature = "test-support"))]
impl<T: Send + 'static> QueueReservation for Queue<T> {
    fn release_slots(&self, count: usize) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.reserved = state.reserved.saturating_sub(count);
    }
}

/// Holds every remaining free slot in a [`super::SoleWriter`]'s bounded queue until dropped.
#[cfg(any(test, feature = "test-support"))]
pub struct FullQueue {
    queue: Arc<dyn QueueReservation>,
    count: usize,
}

#[cfg(any(test, feature = "test-support"))]
impl Drop for FullQueue {
    fn drop(&mut self) {
        self.queue.release_slots(self.count);
    }
}

#[cfg(any(test, feature = "test-support"))]
impl fmt::Debug for FullQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FullQueue")
            .field("reserved_slots", &self.count)
            .finish()
    }
}
