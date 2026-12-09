//! Fuzz-only adapters. `**/fuzzing.rs` is excluded from normal mutation campaigns because
//! these functions do not compile in the application or its unit tests.
pub use super::journal::fuzzing::{decode, decode_with_format, encode, encode_with_format};

/// The production journal decoder's accepted prefix and replay order.
#[derive(Debug, PartialEq, Eq)]
pub struct DurableJournalReplay {
    pub consumed: usize,
    pub canonical: Vec<u8>,
    pub order: Vec<(u64, Option<i64>)>,
}
