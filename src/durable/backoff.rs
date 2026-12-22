//! Minimal full-jitter exponential backoff for durable receipt read retries.
use std::time::Duration;

use rand::Rng;

#[derive(Debug, Clone)]
#[cfg_attr(
    not(any(feature = "sqlx-sqlite", feature = "rusqlite")),
    allow(dead_code)
)]
pub(crate) struct Backoff {
    base: Duration,
    cap: Duration,
    attempt: u32,
    max_attempts: u32,
}

#[cfg_attr(
    not(any(feature = "sqlx-sqlite", feature = "rusqlite")),
    allow(dead_code)
)]
impl Backoff {
    pub(crate) fn new(base: Duration, cap: Duration, max_attempts: u32) -> Self {
        Self {
            base,
            cap,
            attempt: 0,
            max_attempts,
        }
    }

    pub(crate) fn can_retry(&self) -> bool {
        self.attempt < self.max_attempts
    }

    fn ceiling(&self) -> Duration {
        let factor = 2u32.saturating_pow(self.attempt);
        self.base.saturating_mul(factor).min(self.cap)
    }

    pub(crate) fn next_delay(&mut self) -> Duration {
        let ceiling = self.ceiling();
        self.attempt = self.attempt.saturating_add(1);
        if ceiling.is_zero() {
            return Duration::ZERO;
        }
        rand::thread_rng().gen_range(Duration::ZERO..ceiling)
    }
}
