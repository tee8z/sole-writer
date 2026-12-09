//! Versioned, bounded binary records. Complete corrupt records fail closed; incomplete tails
//! were never acknowledged and are truncated before replay. One lock owner appends each queue.
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use anyhow::{anyhow, bail, ensure, Context, Result};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{Entry, MAX_PAYLOAD};

/// Eight-byte magic headers identifying a durable journal's binary framing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalFormat {
    /// Current version 2 magic (108-byte header including microsecond write timestamp).
    pub magic: [u8; 8],
    /// Optional legacy version 1 magic (100-byte header without timestamp) accepted during replay.
    pub legacy_magic: Option<[u8; 8]>,
}

impl JournalFormat {
    /// Default binary framing for `sole-writer` journals (`SOLEWQ02` / legacy `SOLEWQ01`).
    pub const DEFAULT: Self = Self {
        magic: *b"SOLEWQ02",
        legacy_magic: Some(*b"SOLEWQ01"),
    };

    pub const fn new(magic: [u8; 8], legacy_magic: Option<[u8; 8]>) -> Self {
        Self {
            magic,
            legacy_magic,
        }
    }
}

impl Default for JournalFormat {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const HEADER: usize = 108;
const LEGACY_HEADER: usize = 100;
const MAX_BYTES: usize = 8 * 1024 * 1024;

pub(super) struct Journal {
    #[cfg(test)]
    directory: PathBuf,
    #[cfg(test)]
    path: PathBuf,
    inner: Arc<Mutex<FileState>>,
}

// Blocking I/O owns this Arc, including the lock. Aborting its async caller cannot let a
// replacement owner open the journal while an old append is still writing or syncing.
struct FileState {
    /// The queue this journal belongs to, which names its files. The command set supplies it.
    queue: &'static str,
    format: JournalFormat,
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

fn private(file: &File) -> Result<()> {
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.permissions().mode() & 0o077 == 0,
        "queue file must be private"
    );
    Ok(())
}

fn prepare_directory(database: &Path) -> Result<PathBuf> {
    let directory = super::queue_directory(database)?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&directory)?;
    let metadata = fs::symlink_metadata(&directory)?;
    ensure!(
        metadata.is_dir() && metadata.permissions().mode() & 0o077 == 0,
        "queue directory must be private and not a symlink"
    );
    let parent = directory
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)?.sync_all()?;
    Ok(directory)
}

impl Journal {
    pub(super) fn has_room(&self, payload_bytes: usize) -> Result<bool> {
        let state = self
            .inner
            .lock()
            .map_err(|_| anyhow!("queue journal lock poisoned"))?;
        Ok(payload_bytes <= MAX_PAYLOAD && state.length + HEADER + payload_bytes <= MAX_BYTES)
    }

    pub(super) fn open(
        database: &Path,
        queue: &'static str,
        format: JournalFormat,
    ) -> Result<(Self, Vec<Entry>)> {
        let directory = prepare_directory(database)?;
        let lock = options()
            .create(true)
            .truncate(false)
            .open(directory.join(format!("{queue}.lock")))?;
        private(&lock)?;
        lock.try_lock()
            .context("another writer owns the durable queue")?;
        let path = directory.join(format!("{queue}.wal"));
        let mut file = options().create(true).truncate(false).open(&path)?;
        private(&file)?;
        ensure!(
            file.metadata()?.len() <= MAX_BYTES as u64,
            "durable queue exceeds disk limit"
        );
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let (entries, length) = decode(&bytes, format)?;
        file.set_len(length as u64)?;
        file.sync_all()?;
        File::open(&directory)?.sync_all()?;
        let sequence = entries.last().map_or(0, |entry| entry.sequence);
        // Append mode prevents the descriptor used for scanning from overwriting an entry.
        drop(file);
        let file = options().append(true).open(&path)?;
        let state = FileState {
            queue,
            format,
            directory: directory.clone(),
            path: path.clone(),
            _lock: lock,
            file,
            length,
            sequence,
        };
        Ok((
            Self {
                #[cfg(test)]
                directory,
                #[cfg(test)]
                path,
                inner: Arc::new(Mutex::new(state)),
            },
            entries,
        ))
    }

    pub(super) async fn append(&mut self, id: Uuid, payload: Vec<u8>) -> Result<Entry> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            inner
                .lock()
                .map_err(|_| anyhow!("queue journal lock poisoned"))?
                .append(id, payload)
        })
        .await?
    }

    pub(super) async fn compact(&mut self, entries: &[Entry]) -> Result<()> {
        let entries = entries.to_vec();
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            inner
                .lock()
                .map_err(|_| anyhow!("queue journal lock poisoned"))?
                .compact(&entries)
        })
        .await?
    }
}

impl FileState {
    fn append(&mut self, id: Uuid, payload: Vec<u8>) -> Result<Entry> {
        ensure!(payload.len() <= MAX_PAYLOAD, "durable payload too large");
        let sequence = self
            .sequence
            .checked_add(1)
            .context("queue sequence exhausted")?;
        let entry = Entry {
            id,
            sequence,
            // Assign this inside the append owner's lock, immediately before writing the record.
            written_at_micros: Some(
                (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1000)
                    .try_into()
                    .context("journal timestamp out of range")?,
            ),
            payload,
        };
        let bytes = encode(&entry, self.format);
        ensure!(
            self.length + bytes.len() <= MAX_BYTES,
            "durable queue disk limit reached"
        );
        self.file.write_all(&bytes)?;
        self.file.sync_all()?;
        self.length += bytes.len();
        self.sequence = sequence;
        Ok(entry)
    }

    fn compact(&mut self, entries: &[Entry]) -> Result<()> {
        let path = self.directory.join(format!("{}.next", self.queue));
        let mut file = options().create(true).truncate(true).open(&path)?;
        private(&file)?;
        let mut length = 0;
        for entry in entries {
            let bytes = encode(entry, self.format);
            length += bytes.len();
            file.write_all(&bytes)?;
        }
        file.sync_all()?;
        fs::rename(&path, &self.path)?;
        File::open(&self.directory)?.sync_all()?;
        self.file = file;
        self.length = length;
        Ok(())
    }
}

fn encode(entry: &Entry, format: JournalFormat) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER + entry.payload.len());
    let magic = match (entry.written_at_micros, format.legacy_magic) {
        (Some(_), _) => format.magic,
        (None, Some(legacy)) => legacy,
        (None, None) => format.magic,
    };
    bytes.extend_from_slice(&magic);
    bytes.extend_from_slice(&entry.sequence.to_le_bytes());
    bytes.extend_from_slice(&(entry.payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(entry.id.as_bytes());
    bytes.extend_from_slice(&Sha256::digest(&entry.payload));
    if let Some(written_at) = entry.written_at_micros {
        bytes.extend_from_slice(&written_at.to_le_bytes());
    }
    // Authenticate the length independently, before trusting an incomplete payload's size.
    bytes.extend_from_slice(&Sha256::digest(&bytes));
    bytes.extend_from_slice(&entry.payload);
    bytes
}

fn read_header(bytes: &[u8], format: JournalFormat) -> Result<Option<&[u8]>> {
    let min_header = if format.legacy_magic.is_some() {
        LEGACY_HEADER
    } else {
        HEADER
    };
    if bytes.len() < min_header {
        return Ok(None);
    }
    let header_size = if bytes[..8] == format.magic {
        HEADER
    } else if format
        .legacy_magic
        .is_some_and(|legacy| bytes[..8] == legacy)
    {
        LEGACY_HEADER
    } else {
        bail!("unsupported queue journal format");
    };
    if bytes.len() < header_size {
        return Ok(None);
    }
    let header = &bytes[..header_size];
    let checksum_offset = header_size - 32;
    ensure!(
        Sha256::digest(&header[..checksum_offset]).as_slice() == &header[checksum_offset..],
        "queue header checksum mismatch"
    );
    Ok(Some(header))
}

fn decode(bytes: &[u8], format: JournalFormat) -> Result<(Vec<Entry>, usize)> {
    let mut entries = Vec::new();
    let mut offset = 0;
    let mut previous = 0;
    while let Some(header) = read_header(&bytes[offset..], format)? {
        let header_size = header.len();
        let written_at_micros = if header_size == HEADER {
            let micros = i64::from_le_bytes(header[68..76].try_into()?);
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(micros) * 1000)?;
            Some(micros)
        } else {
            None
        };
        let sequence = u64::from_le_bytes(header[8..16].try_into()?);
        let length = u32::from_le_bytes(header[16..20].try_into()?) as usize;
        ensure!(
            length <= MAX_PAYLOAD && sequence > previous,
            "invalid queue record bounds or order"
        );
        if bytes.len() - offset - header_size < length {
            break;
        }
        let payload = &bytes[offset + header_size..offset + header_size + length];
        ensure!(
            Sha256::digest(payload).as_slice() == &header[36..68],
            "queue record checksum mismatch"
        );
        let id = Uuid::from_slice(&header[20..36])?;
        ensure!(!id.is_nil(), "invalid queue operation ID");
        entries.push(Entry {
            id,
            sequence,
            written_at_micros,
            payload: payload.to_vec(),
        });
        previous = sequence;
        offset += header_size + length;
    }
    Ok((entries, offset))
}

#[cfg(fuzzing)]
pub(super) mod fuzzing;

#[cfg(test)]
#[path = "../../tests/internal/durable/journal.rs"]
mod tests;
