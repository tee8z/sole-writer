//! Reach the production journal codec without adding unobservable mutation sites to it.
use anyhow::Result;
use uuid::Uuid;

use super::JournalFormat;
use crate::durable::fuzzing::DurableJournalReplay;

pub fn decode(bytes: &[u8]) -> Result<DurableJournalReplay> {
    decode_with_format(bytes, JournalFormat::default())
}

pub fn decode_with_format(bytes: &[u8], format: JournalFormat) -> Result<DurableJournalReplay> {
    let (entries, consumed) = super::decode(bytes, format)?;
    Ok(DurableJournalReplay {
        consumed,
        canonical: entries
            .iter()
            .flat_map(|entry| super::encode(entry, format))
            .collect(),
        order: entries
            .iter()
            .map(|entry| (entry.sequence, entry.written_at_micros))
            .collect(),
    })
}

pub fn encode(id: Uuid, sequence: u64, written_at_micros: Option<i64>, payload: &[u8]) -> Vec<u8> {
    encode_with_format(
        id,
        sequence,
        written_at_micros,
        payload,
        JournalFormat::default(),
    )
}

pub fn encode_with_format(
    id: Uuid,
    sequence: u64,
    written_at_micros: Option<i64>,
    payload: &[u8],
    format: JournalFormat,
) -> Vec<u8> {
    super::encode(
        &super::Entry {
            id,
            sequence,
            written_at_micros,
            payload: payload.to_vec(),
        },
        format,
    )
}
