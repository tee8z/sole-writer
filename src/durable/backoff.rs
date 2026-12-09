//! Minimal full-jitter exponential backoff for durable receipt read retries.
use std::time::Duration;

use rand::Rng;

#[derive(Debug, Clone)]
pub(super) struct Backoff {
    base: Duration,
    cap: Duration,
    attempt: u32,
    max_attempts: u32,
}

impl Backoff {
    pub(super) fn new(base: Duration, cap: Duration, max_attempts: u32) -> Self {
        Self {
            base,
            cap,
            attempt: 0,
            max_attempts,
        }
    }

    pub(super) fn can_retry(&self) -> bool {
        self.attempt < self.max_attempts
    }

    fn ceiling(&self) -> Duration {
        let factor = 2u32.saturating_pow(self.attempt);
        self.base.saturating_mul(factor).min(self.cap)
    }

    pub(super) fn next_delay(&mut self) -> Duration {
        let ceiling = self.ceiling();
        self.attempt = self.attempt.saturating_add(1);
        if ceiling.is_zero() {
            return Duration::ZERO;
        }
        rand::thread_rng().gen_range(Duration::ZERO..ceiling)
    }
}
