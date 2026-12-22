//! Pure-`std` bounded pool of strictly read-only `rusqlite` connections.

use std::{
    fmt,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

use super::error::{OpenError, ReadError};

struct PoolState {
    idle: Vec<::rusqlite::Connection>,
    /// Total connections currently accounted for (`idle.len() + checked_out + opening`).
    total: usize,
    max: usize,
    closed: bool,
}

struct PoolInner {
    path: PathBuf,
    lock_wait: Duration,
    acquire_timeout: Duration,
    state: Mutex<PoolState>,
    cvar: Condvar,
}

/// Bounded pool of strictly read-only SQLite connections (`SQLITE_OPEN_READ_ONLY` +
/// `PRAGMA query_only = ON`).
#[derive(Clone)]
pub struct ReadPool {
    inner: Arc<PoolInner>,
}

/// A checked-out read-only SQLite connection from a [`ReadPool`].
///
/// Derefs to [`::rusqlite::Connection`] and returns the connection to the pool when dropped (or
/// closes it immediately if the pool was closed while it was checked out).
pub struct ReadConnection {
    pool: Arc<PoolInner>,
    conn: Option<::rusqlite::Connection>,
}

fn open_readonly_connection(
    path: &Path,
    lock_wait: Duration,
) -> Result<::rusqlite::Connection, ::rusqlite::Error> {
    let flags = ::rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
        .union(::rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX);
    let conn = ::rusqlite::Connection::open_with_flags(path, flags)?;
    conn.busy_timeout(lock_wait)?;
    conn.execute_batch("PRAGMA query_only = ON; PRAGMA foreign_keys = ON;")?;
    Ok(conn)
}

impl ReadPool {
    pub(crate) fn open(
        path: &Path,
        max_connections: u32,
        lock_wait: Duration,
        acquire_timeout: Duration,
    ) -> Result<Self, OpenError> {
        if max_connections == 0 {
            return Err(OpenError::InvalidOption(
                "the read-only pool needs at least one connection",
            ));
        }
        let max = usize::try_from(max_connections)
            .map_err(|_| OpenError::InvalidOption("reader_max_connections exceeds usize::MAX"))?;
        // Open one connection eagerly so an unreadable or missing database fails at `open` time.
        let first = open_readonly_connection(path, lock_wait)?;
        let mut idle = Vec::with_capacity(max.min(16));
        idle.push(first);
        Ok(Self {
            inner: Arc::new(PoolInner {
                path: path.to_path_buf(),
                lock_wait,
                acquire_timeout,
                state: Mutex::new(PoolState {
                    idle,
                    total: 1,
                    max,
                    closed: false,
                }),
                cvar: Condvar::new(),
            }),
        })
    }

    /// Acquire a read-only connection, waiting up to the pool's configured acquire timeout.
    pub fn get(&self) -> Result<ReadConnection, ReadError> {
        self.get_timeout(self.inner.acquire_timeout)
    }

    /// Acquire a read-only connection, waiting at most `timeout`.
    ///
    /// Uses a deadline loop so spurious `Condvar` wakeups never cause premature timeouts.
    pub fn get_timeout(&self, timeout: Duration) -> Result<ReadConnection, ReadError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if state.closed {
                return Err(ReadError::Closed);
            }
            if let Some(conn) = state.idle.pop() {
                return Ok(ReadConnection {
                    pool: Arc::clone(&self.inner),
                    conn: Some(conn),
                });
            }
            if state.total < state.max {
                state.total += 1;
                drop(state);
                return match open_readonly_connection(&self.inner.path, self.inner.lock_wait) {
                    Ok(conn) => {
                        let closed = self
                            .inner
                            .state
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .closed;
                        if closed {
                            drop(conn);
                            let mut state =
                                self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            state.total = state.total.saturating_sub(1);
                            self.inner.cvar.notify_all();
                            Err(ReadError::Closed)
                        } else {
                            Ok(ReadConnection {
                                pool: Arc::clone(&self.inner),
                                conn: Some(conn),
                            })
                        }
                    }
                    Err(err) => {
                        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.total = state.total.saturating_sub(1);
                        self.inner.cvar.notify_all();
                        Err(ReadError::Database(err))
                    }
                };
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
                return Err(ReadError::Timeout);
            };
            let (guard, _) = self
                .inner
                .cvar
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner());
            state = guard;
        }
    }

    /// Check out a read-only connection and execute `f` against it.
    pub fn read<T>(
        &self,
        f: impl FnOnce(&::rusqlite::Connection) -> ::rusqlite::Result<T>,
    ) -> Result<T, ReadError> {
        let conn = self.get()?;
        f(&conn).map_err(ReadError::Database)
    }

    /// Check out a read-only connection and execute a fallible closure `f` returning a custom error.
    pub fn try_read<T, E>(
        &self,
        f: impl FnOnce(&::rusqlite::Connection) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<ReadError>,
    {
        let conn = self.get()?;
        f(&conn)
    }

    /// Close the pool, dropping all idle connections immediately and waking any waiters with
    /// [`ReadError::Closed`].
    ///
    /// Already checked-out [`ReadConnection`] handles remain open until dropped, at which point
    /// they close immediately instead of returning to the pool.
    pub fn close(&self) {
        let idle = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            let idle = std::mem::take(&mut state.idle);
            self.inner.cvar.notify_all();
            idle
        };
        let dropped = idle.len();
        drop(idle);
        if dropped > 0 {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.total = state.total.saturating_sub(dropped);
            self.inner.cvar.notify_all();
        }
    }

    /// Close the pool and block until every checked-out [`ReadConnection`] has been dropped and
    /// closed, so SQLite sees no remaining reader handles before the writer connection closes.
    pub(crate) fn close_and_drain(&self) {
        self.close();
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        while state.total != 0 {
            state = self
                .inner
                .cvar
                .wait(state)
                .unwrap_or_else(|e| e.into_inner());
        }
    }
}

impl fmt::Debug for ReadPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("ReadPool")
            .field("path", &self.inner.path)
            .field("idle", &state.idle.len())
            .field("total", &state.total)
            .field("max", &state.max)
            .field("closed", &state.closed)
            .finish()
    }
}

impl Deref for ReadConnection {
    type Target = ::rusqlite::Connection;

    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().expect("connection present until drop")
    }
}

impl Drop for ReadConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let mut state = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed {
                drop(state);
                drop(conn);
                let mut state = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
                state.total = state.total.saturating_sub(1);
                self.pool.cvar.notify_all();
            } else {
                state.idle.push(conn);
                self.pool.cvar.notify_one();
            }
        }
    }
}

impl fmt::Debug for ReadConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadConnection")
            .field("path", &self.pool.path)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, thread};

    #[test]
    fn close_and_drain_completes_when_idle_and_waits_for_checked_out_connection() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("pool-drain.db");
        let conn = ::rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE t(x INTEGER);").unwrap();
        drop(conn);

        // 1. Idle pool drains immediately within 2s (catches `close -> ()` and `!= -> ==`).
        let pool_idle =
            ReadPool::open(&path, 2, Duration::from_secs(1), Duration::from_secs(1)).unwrap();
        let (tx, rx) = mpsc::channel();
        let pool_bg = pool_idle.clone();
        thread::spawn(move || {
            pool_bg.close_and_drain();
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(2))
            .expect("idle close_and_drain must not hang");
        assert!(matches!(pool_idle.get(), Err(ReadError::Closed)));

        // 2. Checked-out connection blocks `close_and_drain` until dropped (catches `Drop -> ()`
        // and `!= -> ==`).
        let pool_busy =
            ReadPool::open(&path, 2, Duration::from_secs(1), Duration::from_secs(1)).unwrap();
        let held = pool_busy.get().unwrap();
        let (tx2, rx2) = mpsc::channel();
        let pool_bg2 = pool_busy.clone();
        thread::spawn(move || {
            pool_bg2.close_and_drain();
            let _ = tx2.send(());
        });
        assert!(
            rx2.recv_timeout(Duration::from_millis(50)).is_err(),
            "close_and_drain must wait while a ReadConnection is still checked out"
        );
        drop(held);
        rx2.recv_timeout(Duration::from_secs(2))
            .expect("close_and_drain must finish promptly once ReadConnection drops");
    }
}
