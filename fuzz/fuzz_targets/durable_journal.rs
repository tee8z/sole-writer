//! Fuzz target for `sole-writer`'s durable journal binary codec (`SOLEWQ01`, 108-byte header).
//!
//! Input: raw bytes passed directly to `decode`, plus (when `data.len() >= 35`) structured
//! inputs encoded through the production encoder so mutations reach past the SHA-256 header
//! and payload checksums:
//!
//! - Any bytes yield a replayed prefix or an error, never a panic.
//! - Accepted prefixes re-encode identically and re-decode to the exact same replay.
//! - Sequences rise strictly, timestamps are valid UTC calendar dates, and each record is >= 108 B.
//! - Equal and decreasing timestamps are accepted because sequence determines replay order.
//! - Truncating valid records at any byte replays the exact complete prefix (torn tails truncate).
//! - Flipping any single bit anywhere in valid records fails decoding closed.
#![no_main]

use libfuzzer_sys::fuzz_target;
use sole_writer::durable::fuzzing::{decode, encode, DurableJournalReplay};
use time::OffsetDateTime;
use uuid::Uuid;

fn check(bytes: &[u8]) -> Option<DurableJournalReplay> {
    let replay = decode(bytes).ok()?;
    assert!(replay.consumed <= bytes.len());
    assert_eq!(replay.canonical, bytes[..replay.consumed]);
    assert!(replay.order.len() <= replay.consumed / 108);
    let mut previous = 0;
    for &(sequence, timestamp) in &replay.order {
        assert!(sequence > previous);
        previous = sequence;
        assert!(OffsetDateTime::from_unix_timestamp_nanos(i128::from(timestamp) * 1000).is_ok());
    }
    assert_eq!(decode(&replay.canonical).unwrap(), replay);
    Some(replay)
}

fuzz_target!(|data: &[u8]| {
    check(data);
    if data.len() < 35 {
        return;
    }
    let flags = data[0];
    let id = if flags & 2 == 0 {
        Uuid::from_u128(1)
    } else {
        Uuid::from_slice(&data[1..17]).unwrap()
    };
    let sequence = if flags & 1 == 0 {
        1
    } else {
        u64::from_le_bytes(data[17..25].try_into().unwrap())
    };
    let timestamp = if flags & 4 == 0 {
        0
    } else {
        i64::from_le_bytes(data[25..33].try_into().unwrap())
    };
    let payload = &data[35..data.len().min(35 + 8193)];
    let timestamps = [timestamp, timestamp, timestamp.saturating_sub(1)];
    let mut bytes = Vec::new();
    let mut ends = Vec::new();
    let mut expected = Vec::new();
    for (index, &written_at) in timestamps.iter().enumerate() {
        let next = sequence.saturating_add(index as u64);
        bytes.extend(encode(id, next, written_at, payload));
        ends.push(bytes.len());
        expected.push((next, written_at));
    }
    let valid = !id.is_nil()
        && sequence > 0
        && sequence.checked_add(2).is_some()
        && payload.len() <= 8192
        && timestamps.iter().all(|&micros| {
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(micros) * 1000).is_ok()
        });
    let replay = check(&bytes);
    assert_eq!(replay.is_some(), valid);
    if let Some(replay) = replay {
        assert_eq!(replay.consumed, bytes.len());
        assert_eq!(replay.order, expected);
        let cut =
            usize::from(u16::from_le_bytes(data[33..35].try_into().unwrap())) % (bytes.len() + 1);
        let prefix = check(&bytes[..cut]).unwrap();
        let count = ends.iter().take_while(|&&end| end <= cut).count();
        assert_eq!(prefix.order, expected[..count]);
        assert_eq!(prefix.consumed, count.checked_sub(1).map_or(0, |i| ends[i]));
        let corrupt = cut % bytes.len();
        bytes[corrupt] ^= 1;
        assert!(decode(&bytes).is_err());
    }
});
