//! Reach the production journal codec without adding unobservable mutation sites to it.
use uuid::Uuid;

use crate::durable::{fuzzing::DurableJournalReplay, DurableError};

pub fn decode(bytes: &[u8]) -> Result<DurableJournalReplay, DurableError> {
    let (entries, consumed) = super::decode(bytes)?;
    Ok(DurableJournalReplay {
        consumed,
        canonical: entries.iter().flat_map(super::encode).collect(),
        order: entries
            .iter()
            .map(|entry| (entry.sequence, entry.written_at_micros))
            .collect(),
    })
}

pub fn encode(id: Uuid, sequence: u64, written_at_micros: i64, payload: &[u8]) -> Vec<u8> {
    super::encode(&super::Entry {
        id,
        sequence,
        written_at_micros,
        payload: payload.to_vec(),
    })
}
