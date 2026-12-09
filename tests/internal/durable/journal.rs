use super::*;
use std::io::Write;

/// The journal takes its queue's name from the command set; these tests use the kernel's own.
const QUEUE: &str = crate::durable::TEST_QUEUE;

fn open_journal(database: &Path) -> anyhow::Result<(Journal, Vec<Entry>)> {
    Journal::open(database, QUEUE, JournalFormat::default())
}

fn encode(entry: &Entry) -> Vec<u8> {
    super::encode(entry, JournalFormat::default())
}

fn decode(bytes: &[u8]) -> Result<(Vec<Entry>, usize)> {
    super::decode(bytes, JournalFormat::default())
}

/// Record bytes. The codec carries a payload unchanged and never reads its shape.
fn payload() -> Vec<u8> {
    b"a journaled operation".to_vec()
}

/// Fixed field values for the golden record below, so one record has one encoding and that
/// encoding needs no clock and no random identifier.
const GOLDEN_ID: &str = "31323334-3536-3738-393a-3b3c3d3e3f40";
const GOLDEN_SEQUENCE: u64 = 7;
const GOLDEN_WRITTEN_AT_MICROS: i64 = 1_762_000_000_123_456;

/// The payload the golden record carries, 24 bytes of opaque bytes.
fn golden_payload() -> Vec<u8> {
    b"a golden journal payload".to_vec()
}

/// The 132 bytes [`golden_entry`] encodes to: a 108-byte header and the payload, field by field.
///
/// Written out, never encoded again: the journal files under `<database>.queues/` hold this
/// layout, and no release migrates them, so a change to it has to fail here. A format checked
/// only against its own codec is not checked.
fn golden_record() -> Vec<u8> {
    [
        // The version 2 magic, `SOLEWQ02`, which selects the 108-byte header.
        b"\x53\x4f\x4c\x45\x57\x51\x30\x32".as_slice(),
        // The sequence at offset 8, little-endian u64: GOLDEN_SEQUENCE.
        b"\x07\x00\x00\x00\x00\x00\x00\x00",
        // The payload length at offset 16, little-endian u32: 24 bytes.
        b"\x18\x00\x00\x00",
        // The operation UUID, 16 bytes at offset 20: GOLDEN_ID.
        b"\x31\x32\x33\x34\x35\x36\x37\x38\x39\x3a\x3b\x3c\x3d\x3e\x3f\x40",
        // SHA-256 of the payload, 32 bytes at offset 36, which the decoder holds the payload to.
        b"\xc0\x37\x51\x07\x92\xdc\x9b\xcd\x8d\x4c\xae\x2a\x15\x5d\x70\x3d",
        b"\xf2\x0c\x26\x12\x06\x08\x79\xd4\x31\xf7\x51\x52\x4f\x7d\x08\x4d",
        // The write time at offset 68, little-endian i64 microseconds: GOLDEN_WRITTEN_AT_MICROS.
        b"\x40\x02\x1a\x98\x87\x42\x06\x00",
        // SHA-256 of the 76 header bytes above, at offset 76. It authenticates the length before
        // the decoder trusts an incomplete payload's size, so it covers no payload byte.
        b"\x72\xd9\x09\x50\x1c\xea\xba\x14\x51\x03\x5c\xc9\xb0\x2b\xd6\xf4",
        b"\x35\x39\x93\x62\x3d\xc5\xbb\xe4\x4c\x5c\x5d\xd6\x71\x68\xcd\x16",
        // The payload, from offset 108 to the end of the record.
        b"\x61\x20\x67\x6f\x6c\x64\x65\x6e\x20\x6a\x6f\x75\x72\x6e\x61\x6c",
        b"\x20\x70\x61\x79\x6c\x6f\x61\x64",
    ]
    .concat()
}

fn golden_entry() -> Entry {
    Entry {
        id: Uuid::parse_str(GOLDEN_ID).unwrap(),
        sequence: GOLDEN_SEQUENCE,
        written_at_micros: Some(GOLDEN_WRITTEN_AT_MICROS),
        payload: golden_payload(),
    }
}

/// The record framing itself, against the bytes a reader of the journal file sees rather than
/// against the encoder: the header, its own digest, and where the payload starts.
#[test]
fn a_journal_record_encodes_to_the_golden_framing() {
    let record = golden_record();
    assert_eq!(record.len(), 132, "108 header bytes and a 24-byte payload");
    assert_eq!(encode(&golden_entry()), record);
    assert_eq!(&record[108..], golden_payload().as_slice());
}

/// The other direction, so a change to the decoder alone is caught too: the golden bytes read
/// back as the fields they were written from, and the whole record is consumed.
#[test]
fn the_golden_journal_record_decodes_to_the_fields_it_was_built_from() {
    let record = golden_record();
    let (entries, valid) = decode(&record).unwrap();
    assert_eq!(valid, record.len());
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, Uuid::parse_str(GOLDEN_ID).unwrap());
    assert_eq!(entries[0].sequence, GOLDEN_SEQUENCE);
    assert_eq!(entries[0].written_at_micros, Some(GOLDEN_WRITTEN_AT_MICROS));
    assert_eq!(entries[0].payload, golden_payload());
}

#[test]
fn a_bare_database_filename_can_create_its_journal_in_the_current_directory() {
    const CHILD_DIRECTORY: &str = "SOLE_WRITER_TEST_BARE_JOURNAL_DIRECTORY";
    if let Some(directory) = std::env::var_os(CHILD_DIRECTORY) {
        assert_eq!(
            std::env::current_dir().unwrap(),
            PathBuf::from(directory).canonicalize().unwrap()
        );
        let (journal, entries) = open_journal(Path::new("bare.db")).unwrap();
        assert!(entries.is_empty());
        assert!(journal.path.is_file());
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("durable::journal::tests::a_bare_database_filename_can_create_its_journal_in_the_current_directory")
        .env(CHILD_DIRECTORY, directory.path())
        .current_dir(directory.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&result.stdout);
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(result.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed; 0 failed"), "{stdout}");
}

#[tokio::test]
async fn synced_records_reopen_in_order_and_a_second_owner_cannot_open_the_queue() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    let (mut journal, entries) = open_journal(&path).unwrap();
    assert!(entries.is_empty());
    assert!(open_journal(&path).is_err());
    let before = OffsetDateTime::now_utc().unix_timestamp_nanos() / 1000;
    let first = journal.append(Uuid::new_v4(), payload()).await.unwrap();
    let second = journal.append(Uuid::new_v4(), payload()).await.unwrap();
    let after = OffsetDateTime::now_utc().unix_timestamp_nanos() / 1000;
    for entry in [&first, &second] {
        let written_at = i128::from(entry.written_at_micros.unwrap());
        assert!((before..=after).contains(&written_at));
    }
    assert_eq!(
        fs::metadata(&journal.directory)
            .unwrap()
            .permissions()
            .mode()
            & 0o077,
        0
    );
    assert_eq!(
        fs::metadata(&journal.path).unwrap().permissions().mode() & 0o077,
        0
    );
    drop(journal);
    let (mut journal, entries) = open_journal(&path).unwrap();
    assert_eq!(
        entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        [first.id, second.id]
    );
    assert_eq!(entries[0].written_at_micros, first.written_at_micros);
    assert_eq!(entries[1].written_at_micros, second.written_at_micros);
    journal.compact(&entries[1..]).await.unwrap();
    let third = journal.append(Uuid::new_v4(), payload()).await.unwrap();
    drop(journal);
    let (_, entries) = open_journal(&path).unwrap();
    assert_eq!(
        entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        [second.id, third.id]
    );
    assert_eq!(entries[0].written_at_micros, second.written_at_micros);
    assert_eq!(entries[1].written_at_micros, third.written_at_micros);
    assert!(entries[0].sequence < entries[1].sequence);
}

#[tokio::test]
async fn incomplete_tails_are_truncated_but_complete_corruption_is_never_silently_discarded() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    let (mut journal, _) = open_journal(&path).unwrap();
    let first = journal.append(Uuid::new_v4(), payload()).await.unwrap();
    let good = encode(&first);
    let second = encode(&Entry {
        id: Uuid::new_v4(),
        sequence: 2,
        written_at_micros: first.written_at_micros,
        payload: payload(),
    });
    for cut in 0..second.len() {
        let bytes = [good.as_slice(), &second[..cut]].concat();
        let (entries, valid) = decode(&bytes).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(valid, good.len());
    }
    let journal_path = journal.path.clone();
    drop(journal);
    OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(&second[..HEADER + 1])
        .unwrap();
    let (journal, entries) = open_journal(&path).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        fs::metadata(&journal_path).unwrap().len(),
        good.len() as u64
    );
    drop(journal);
    let mut corrupt = second;
    *corrupt.last_mut().unwrap() ^= 1;
    OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(&corrupt)
        .unwrap();
    assert!(open_journal(&path).is_err());
}

#[test]
fn unsupported_formats_and_oversized_records_fail_before_allocating_payloads() {
    let mut bytes = encode(&Entry {
        id: Uuid::new_v4(),
        sequence: 1,
        written_at_micros: Some(1_762_000_000_123_456),
        payload: payload(),
    });
    bytes[0] ^= 1;
    assert!(decode(&bytes).is_err());
    bytes[..8].copy_from_slice(&JournalFormat::DEFAULT.magic);
    bytes[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
    let header_hash = Sha256::digest(&bytes[..HEADER - 32]);
    bytes[HEADER - 32..HEADER].copy_from_slice(&header_hash);
    assert!(decode(&bytes).is_err());
}

#[test]
fn a_complete_empty_record_is_replayed_at_both_header_boundaries() {
    for written_at_micros in [None, Some(1_762_000_000_123_456)] {
        let id = Uuid::new_v4();
        let bytes = encode(&Entry {
            id,
            sequence: 1,
            written_at_micros,
            payload: Vec::new(),
        });
        let (entries, valid) = decode(&bytes).unwrap();
        assert_eq!(valid, bytes.len());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, id);
        assert!(entries[0].payload.is_empty());
        assert_eq!(entries[0].written_at_micros, written_at_micros);
    }
}

#[test]
fn checksummed_unknown_formats_cannot_masquerade_as_legacy_records() {
    for written_at_micros in [None, Some(1_762_000_000_123_456)] {
        let mut bytes = encode(&Entry {
            id: Uuid::new_v4(),
            sequence: 1,
            written_at_micros,
            payload: payload(),
        });
        bytes[0] ^= 1;
        let header_size = if written_at_micros.is_some() {
            108
        } else {
            100
        };
        // A valid checksum must not make an unsupported format acceptable.
        let checksum = Sha256::digest(&bytes[..header_size - 32]);
        bytes[header_size - 32..header_size].copy_from_slice(&checksum);
        assert!(decode(&bytes).is_err());
    }
}

#[test]
fn preexisting_queue_files_must_be_private_before_they_can_be_opened() {
    for name in [format!("{QUEUE}.lock"), format!("{QUEUE}.wal")] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("state.db");
        let (journal, _) = open_journal(&database).unwrap();
        let file = journal.directory.join(&name);
        drop(journal);
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(open_journal(&database).is_err(), "accepted public {name}");
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(open_journal(&database).is_ok(), "refused private {name}");
    }
}

#[tokio::test]
async fn a_public_compaction_file_cannot_replace_the_private_journal() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("state.db");
    let (mut journal, _) = open_journal(&database).unwrap();
    let entry = journal.append(Uuid::new_v4(), payload()).await.unwrap();
    let original = fs::read(&journal.path).unwrap();
    let next = journal.directory.join(format!("{QUEUE}.next"));
    fs::write(&next, b"preexisting staging file").unwrap();
    fs::set_permissions(&next, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(journal.compact(std::slice::from_ref(&entry)).await.is_err());
    assert_eq!(fs::read(&journal.path).unwrap(), original);
    fs::set_permissions(&next, fs::Permissions::from_mode(0o600)).unwrap();
    journal.compact(std::slice::from_ref(&entry)).await.unwrap();
    drop(journal);
    let (_, entries) = open_journal(&database).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, entry.id);
}

#[test]
fn sequence_preserves_order_when_utc_timestamps_match_or_move_backward() {
    let now = 1_762_000_000_123_456;
    let expected = [now, now, now - 1_000_000];
    let bytes: Vec<u8> = expected
        .iter()
        .enumerate()
        .flat_map(|(index, &written_at)| {
            encode(&Entry {
                id: Uuid::new_v4(),
                sequence: index as u64 + 1,
                written_at_micros: Some(written_at),
                payload: payload(),
            })
        })
        .collect();
    let (entries, valid) = decode(&bytes).unwrap();
    assert_eq!(valid, bytes.len());
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.sequence)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.written_at_micros.unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    let mut corrupt = bytes;
    corrupt[68] ^= 1;
    assert!(decode(&corrupt).is_err());
    // Even a correctly checksummed timestamp must fit the supported UTC calendar range.
    corrupt[68..76].copy_from_slice(&i64::MAX.to_le_bytes());
    let checksum = Sha256::digest(&corrupt[..HEADER - 32]);
    corrupt[HEADER - 32..HEADER].copy_from_slice(&checksum);
    assert!(decode(&corrupt).is_err());
}

#[tokio::test]
async fn older_records_survive_mixed_version_replay_and_compaction_without_inventing_a_timestamp() {
    // Fixed version 1 record, generated before the UTC timestamp field was introduced.
    let legacy = hex::decode(concat!(
        "534f4c45575130310100000000000000060000009d3d0660c72a4fce899d553ec647ece0",
        "c49fea7425fa7f8699897a97c159c6690267d9003bb78c53fafa8fc15c325d84",
        "971321f25ba83a5aa59feb1e8485b7e1db6e1aa56c938484c56a8bdf1d6cd410",
        "6c6567616379"
    ))
    .unwrap();
    for cut in 0..legacy.len() {
        let (entries, valid) = decode(&legacy[..cut]).unwrap();
        assert!(entries.is_empty());
        assert_eq!(valid, 0);
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    let (journal, _) = open_journal(&path).unwrap();
    let wal = journal.path.clone();
    drop(journal);
    fs::write(&wal, &legacy).unwrap();
    let (mut journal, mut entries) = open_journal(&path).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].written_at_micros, None);
    assert_eq!(entries[0].payload, b"legacy");
    let new = journal.append(Uuid::new_v4(), payload()).await.unwrap();
    assert_eq!(new.sequence, 2);
    assert!(new.written_at_micros.is_some());
    entries.push(new.clone());
    journal.compact(&entries).await.unwrap();
    drop(journal);
    assert_eq!(&fs::read(&wal).unwrap()[..legacy.len()], &legacy);
    let (_, entries) = open_journal(&path).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].written_at_micros, None);
    assert_eq!(entries[1].id, new.id);
    assert_eq!(entries[1].written_at_micros, new.written_at_micros);
}

#[tokio::test]
async fn disk_quota_bounds_growth_and_compaction_restores_admission_without_losing_pending_records()
{
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    let (mut journal, _) = open_journal(&path).unwrap();
    let payload = vec![42; MAX_PAYLOAD];
    let mut ids = Vec::new();
    assert!(!journal.has_room(MAX_PAYLOAD + 1).unwrap());
    while journal.has_room(payload.len()).unwrap() {
        let entry = journal
            .append(Uuid::new_v4(), payload.clone())
            .await
            .unwrap();
        ids.push(entry.id);
    }
    let wal = journal.path.clone();
    let full_length = fs::metadata(&wal).unwrap().len() as usize;
    // Assert the independent 8 MiB contract, rather than sharing the implementation's limit.
    let expected_limit = 8_388_608;
    assert!(full_length <= expected_limit);
    assert!(expected_limit - full_length < HEADER + MAX_PAYLOAD);
    assert!(journal
        .append(Uuid::new_v4(), payload.clone())
        .await
        .is_err());
    assert_eq!(fs::metadata(&wal).unwrap().len() as usize, full_length);
    drop(journal);

    let (mut journal, entries) = open_journal(&path).unwrap();
    assert_eq!(
        entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        ids
    );
    assert!(!journal.has_room(payload.len()).unwrap());
    journal.compact(&entries[1..]).await.unwrap();
    assert!(journal.has_room(payload.len()).unwrap());
    let replacement = journal.append(Uuid::new_v4(), payload).await.unwrap();
    assert_eq!(fs::metadata(&wal).unwrap().len() as usize, full_length);
    assert!(!journal.has_room(MAX_PAYLOAD).unwrap());
    assert!(journal
        .append(Uuid::new_v4(), vec![42; MAX_PAYLOAD])
        .await
        .is_err());
    assert_eq!(fs::metadata(&wal).unwrap().len() as usize, full_length);
    drop(journal);

    let (mut journal, entries) = open_journal(&path).unwrap();
    let expected: Vec<_> = ids[1..]
        .iter()
        .copied()
        .chain(std::iter::once(replacement.id))
        .collect();
    assert_eq!(
        entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        expected
    );
    journal.compact(&[]).await.unwrap();
    assert_eq!(fs::metadata(&wal).unwrap().len(), 0);
    assert!(journal.has_room(MAX_PAYLOAD).unwrap());
}

#[test]
fn queue_symlinks_cannot_redirect_scanning_or_truncation_into_another_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    let (journal, _) = open_journal(&path).unwrap();
    let wal = journal.path.clone();
    let lock = journal.directory.join(format!("{QUEUE}.lock"));
    drop(journal);
    let protected = directory.path().join("protected");
    std::fs::write(&protected, b"do not truncate this file").unwrap();
    std::fs::remove_file(&wal).unwrap();
    std::os::unix::fs::symlink(&protected, &wal).unwrap();
    assert!(open_journal(&path).is_err());
    assert_eq!(
        std::fs::read(&protected).unwrap(),
        b"do not truncate this file"
    );
    std::fs::remove_file(&wal).unwrap();
    std::fs::remove_file(&lock).unwrap();
    std::os::unix::fs::symlink(&protected, &lock).unwrap();
    assert!(open_journal(&path).is_err());
    assert_eq!(
        std::fs::read(&protected).unwrap(),
        b"do not truncate this file"
    );
}

#[test]
fn custom_journal_format_round_trips_and_rejects_other_magic() {
    let custom = JournalFormat::new(*b"CUSTOM02", Some(*b"CUSTOM01"));
    let entry = golden_entry();
    let encoded = super::encode(&entry, custom);
    assert_eq!(&encoded[..8], b"CUSTOM02");
    let (decoded, consumed) = super::decode(&encoded, custom).unwrap();
    assert_eq!(consumed, encoded.len());
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].id, entry.id);
    assert_eq!(decoded[0].payload, entry.payload);
    // The default format refuses a custom magic header.
    assert!(super::decode(&encoded, JournalFormat::default()).is_err());
}
