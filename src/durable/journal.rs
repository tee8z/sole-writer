//! Versioned, bounded binary records. Complete corrupt records fail closed; incomplete tails
//! were never acknowledged and are truncated before replay. One lock owner appends each queue.
#![cfg_attr(
    not(any(feature = "sqlx-sqlite", feature = "rusqlite")),
    allow(dead_code)
)]

use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{DurableError, Entry, MAX_PAYLOAD};

const MAGIC: &[u8; 8] = b"SOLEWQ01";
const HEADER: usize = 108;
const MAX_BYTES: usize = 8 * 1024 * 1024;

pub(crate) struct Journal {
    #[cfg(all(test, feature = "sqlx-sqlite"))]
    directory: PathBuf,
    #[cfg(all(test, feature = "sqlx-sqlite"))]
    path: PathBuf,
    inner: Arc<Mutex<FileState>>,
}

// Blocking I/O owns this Arc, including the lock. Aborting its async caller cannot let a
// replacement owner open the journal while an old append is still writing or syncing.
struct FileState {
    /// The queue this journal belongs to, which names its files. The command set supplies it.
    queue: &'static str,
    directory: PathBuf,
    path: PathBuf,
    _lock: File,
    file: File,
    length: usize,
    sequence: u64,
}

fn options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW);
    options
}

fn private(file: &File) -> Result<(), DurableError> {
    let metadata = file.metadata()?;
    if !(metadata.is_file() && metadata.permissions().mode() & 0o077 == 0) {
        return Err(DurableError::msg("queue file must be private"));
    }
    Ok(())
}

fn prepare_directory(database: &Path) -> Result<PathBuf, DurableError> {
    let directory = super::queue_directory(database)?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&directory)?;
    let metadata = fs::symlink_metadata(&directory)?;
    if !(metadata.is_dir() && metadata.permissions().mode() & 0o077 == 0) {
        return Err(DurableError::msg(
            "queue directory must be private and not a symlink",
        ));
    }
    let parent = directory
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)?.sync_all()?;
    Ok(directory)
}

impl Journal {
    pub(crate) fn has_room(&self, payload_bytes: usize) -> Result<bool, DurableError> {
        let state = self
            .inner
            .lock()
            .map_err(|_| DurableError::msg("queue journal lock poisoned"))?;
        Ok(payload_bytes <= MAX_PAYLOAD
            && state
                .length
                .checked_add(HEADER)
                .and_then(|n| n.checked_add(payload_bytes))
                .is_some_and(|total| total <= MAX_BYTES))
    }

    pub(crate) fn open(
        database: &Path,
        queue: &'static str,
    ) -> Result<(Self, Vec<Entry>), DurableError> {
        if queue.is_empty() || queue.contains(['/', '\\']) || queue.contains("..") {
            return Err(DurableError::msg("invalid durable queue name"));
        }
        let directory = prepare_directory(database)?;
        let lock = options()
            .create(true)
            .truncate(false)
            .open(directory.join(format!("{queue}.lock")))?;
        private(&lock)?;
        lock.try_lock().map_err(|error| {
            DurableError::with_source("another writer owns the durable queue", error)
        })?;
        let path = directory.join(format!("{queue}.wal"));
        let mut file = options().create(true).truncate(false).open(&path)?;
        private(&file)?;
        if file.metadata()?.len() > MAX_BYTES as u64 {
            return Err(DurableError::msg("durable queue exceeds disk limit"));
        }
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let (entries, length) = decode(&bytes)?;
        file.set_len(length as u64)?;
        file.sync_all()?;
        File::open(&directory)?.sync_all()?;
        let sequence = entries.last().map_or(0, |entry| entry.sequence);
        // Append mode prevents the descriptor used for scanning from overwriting an entry.
        drop(file);
        let file = options().append(true).open(&path)?;
        let state = FileState {
            queue,
            #[cfg(all(test, feature = "sqlx-sqlite"))]
            directory: directory.clone(),
            #[cfg(not(all(test, feature = "sqlx-sqlite")))]
            directory,
            #[cfg(all(test, feature = "sqlx-sqlite"))]
            path: path.clone(),
            #[cfg(not(all(test, feature = "sqlx-sqlite")))]
            path,
            _lock: lock,
            file,
            length,
            sequence,
        };
        Ok((
            Self {
                #[cfg(all(test, feature = "sqlx-sqlite"))]
                directory,
                #[cfg(all(test, feature = "sqlx-sqlite"))]
                path,
                inner: Arc::new(Mutex::new(state)),
            },
            entries,
        ))
    }

    pub(crate) fn append_sync(
        &mut self,
        id: Uuid,
        payload: Vec<u8>,
    ) -> Result<Entry, DurableError> {
        self.inner
            .lock()
            .map_err(|_| DurableError::msg("queue journal lock poisoned"))?
            .append(id, payload)
    }

    pub(crate) fn compact_sync(&mut self, entries: &[Entry]) -> Result<(), DurableError> {
        self.inner
            .lock()
            .map_err(|_| DurableError::msg("queue journal lock poisoned"))?
            .compact(entries)
    }

    #[cfg(feature = "sqlx-sqlite")]
    pub(super) async fn append(&mut self, id: Uuid, payload: Vec<u8>) -> anyhow::Result<Entry> {
        let mut journal = Self {
            #[cfg(test)]
            directory: self.directory.clone(),
            #[cfg(test)]
            path: self.path.clone(),
            inner: self.inner.clone(),
        };
        Ok(tokio::task::spawn_blocking(move || journal.append_sync(id, payload)).await??)
    }

    #[cfg(feature = "sqlx-sqlite")]
    pub(super) async fn compact(&mut self, entries: &[Entry]) -> anyhow::Result<()> {
        let entries = entries.to_vec();
        let mut journal = Self {
            #[cfg(test)]
            directory: self.directory.clone(),
            #[cfg(test)]
            path: self.path.clone(),
            inner: self.inner.clone(),
        };
        Ok(tokio::task::spawn_blocking(move || journal.compact_sync(&entries)).await??)
    }
}

impl FileState {
    fn append(&mut self, id: Uuid, payload: Vec<u8>) -> Result<Entry, DurableError> {
        if payload.len() > MAX_PAYLOAD {
            return Err(DurableError::msg("durable payload too large"));
        }
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| DurableError::msg("queue sequence exhausted"))?;
        let entry = Entry {
            id,
            sequence,
            // Assign this inside the append owner's lock, immediately before writing the record.
            written_at_micros: (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1000)
                .try_into()
                .map_err(|error| {
                    DurableError::with_source("journal timestamp out of range", error)
                })?,
            payload,
        };
        let bytes = encode(&entry);
        if self.length + bytes.len() > MAX_BYTES {
            return Err(DurableError::msg("durable queue disk limit reached"));
        }
        self.file.write_all(&bytes)?;
        self.file.sync_all()?;
        self.length += bytes.len();
        self.sequence = sequence;
        Ok(entry)
    }

    fn compact(&mut self, entries: &[Entry]) -> Result<(), DurableError> {
        let path = self.directory.join(format!("{}.next", self.queue));
        let mut file = options().create(true).truncate(true).open(&path)?;
        private(&file)?;
        let mut length = 0;
        for entry in entries {
            let bytes = encode(entry);
            length += bytes.len();
            file.write_all(&bytes)?;
        }
        file.sync_all()?;
        fs::rename(&path, &self.path)?;
        File::open(&self.directory)?.sync_all()?;
        drop(file);
        // Reopen with `O_APPEND` so subsequent appends remain append-only just like `open()`.
        self.file = options().append(true).open(&self.path)?;
        self.length = length;
        Ok(())
    }
}

fn encode(entry: &Entry) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER + entry.payload.len());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&entry.sequence.to_le_bytes());
    bytes.extend_from_slice(&(entry.payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(entry.id.as_bytes());
    bytes.extend_from_slice(&Sha256::digest(&entry.payload));
    bytes.extend_from_slice(&entry.written_at_micros.to_le_bytes());
    // Authenticate the length independently, before trusting an incomplete payload's size.
    bytes.extend_from_slice(&Sha256::digest(&bytes));
    bytes.extend_from_slice(&entry.payload);
    bytes
}

fn read_header(bytes: &[u8]) -> Result<Option<&[u8]>, DurableError> {
    if bytes.len() < HEADER {
        return Ok(None);
    }
    if &bytes[..8] != MAGIC {
        return Err(DurableError::msg("unsupported queue journal format"));
    }
    let header = &bytes[..HEADER];
    let checksum_offset = HEADER - 32;
    if Sha256::digest(&header[..checksum_offset]).as_slice() != &header[checksum_offset..] {
        return Err(DurableError::msg("queue header checksum mismatch"));
    }
    Ok(Some(header))
}

fn decode(bytes: &[u8]) -> Result<(Vec<Entry>, usize), DurableError> {
    let mut entries = Vec::new();
    let mut offset = 0;
    let mut previous = 0;
    while let Some(header) = read_header(&bytes[offset..])? {
        let written_at_micros = i64::from_le_bytes(
            header[68..76]
                .try_into()
                .map_err(|error| DurableError::with_source("invalid journal header", error))?,
        );
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(written_at_micros) * 1000)
            .map_err(|error| DurableError::with_source("journal timestamp out of range", error))?;
        let sequence = u64::from_le_bytes(
            header[8..16]
                .try_into()
                .map_err(|error| DurableError::with_source("invalid journal header", error))?,
        );
        let length = u32::from_le_bytes(
            header[16..20]
                .try_into()
                .map_err(|error| DurableError::with_source("invalid journal header", error))?,
        ) as usize;
        if length > MAX_PAYLOAD || sequence <= previous {
            return Err(DurableError::msg("invalid queue record bounds or order"));
        }
        if bytes.len() - offset - HEADER < length {
            break;
        }
        let payload = &bytes[offset + HEADER..offset + HEADER + length];
        if Sha256::digest(payload).as_slice() != &header[36..68] {
            return Err(DurableError::msg("queue record checksum mismatch"));
        }
        let id = Uuid::from_slice(&header[20..36])
            .map_err(|error| DurableError::with_source("invalid queue operation ID", error))?;
        if id.is_nil() {
            return Err(DurableError::msg("invalid queue operation ID"));
        }
        entries.push(Entry {
            id,
            sequence,
            written_at_micros,
            payload: payload.to_vec(),
        });
        previous = sequence;
        offset += HEADER + length;
    }
    Ok((entries, offset))
}

#[cfg(fuzzing)]
pub(super) mod fuzzing;

#[cfg(all(test, feature = "sqlx-sqlite"))]
#[path = "../../tests/internal/durable/journal.rs"]
mod tests;
