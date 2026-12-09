//! Version manifest: an append-only log of CRC-framed edits plus a CURRENT
//! pointer file. A corrupt or truncated tail is recoverable: the valid
//! prefix still describes a consistent (older) version, and files referenced
//! only by the lost tail are detected as orphans and quarantined by group.

use crate::crc::crc32c;
use crate::sst::{FileMeta, take_u32, take_u64};
use crate::{Error, Result};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

const TAG_SNAPSHOT: u8 = 1;
const TAG_ADD_FILE: u8 = 2;
const TAG_REMOVE_FILE: u8 = 3;
const TAG_SEAL_GENERATION: u8 = 4;

#[derive(Debug, Clone, Default)]
pub struct VersionState {
    pub live: BTreeMap<u64, FileMeta>,
    pub next_file_id: u64,
    pub next_group_id: u64,
    pub generation: u64,
    pub next_seq: u64,
}

impl VersionState {
    pub fn new() -> Self {
        VersionState {
            live: BTreeMap::new(),
            next_file_id: 1,
            next_group_id: 1,
            generation: 0,
            next_seq: 1,
        }
    }

    fn apply(&mut self, rec: &Record) {
        match rec {
            Record::Snapshot {
                files,
                next_file_id,
                next_group_id,
                generation,
                next_seq,
            } => {
                self.live = files.iter().map(|f| (f.file_id, f.clone())).collect();
                self.next_file_id = *next_file_id;
                self.next_group_id = *next_group_id;
                self.generation = *generation;
                self.next_seq = *next_seq;
            }
            Record::AddFile(meta) => {
                self.live.insert(meta.file_id, meta.clone());
                self.next_file_id = self.next_file_id.max(meta.file_id + 1);
                self.next_group_id = self.next_group_id.max(meta.group_id + 1);
                self.generation = self.generation.max(meta.generation);
                self.next_seq = self.next_seq.max(meta.max_seq + 1);
            }
            Record::RemoveFile(file_id) => {
                self.live.remove(file_id);
            }
            Record::SealGeneration(generation) => {
                self.generation = self.generation.max(*generation);
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum Record {
    Snapshot {
        files: Vec<FileMeta>,
        next_file_id: u64,
        next_group_id: u64,
        generation: u64,
        next_seq: u64,
    },
    AddFile(FileMeta),
    RemoveFile(u64),
    SealGeneration(u64),
}

impl Record {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Record::Snapshot {
                files,
                next_file_id,
                next_group_id,
                generation,
                next_seq,
            } => {
                out.push(TAG_SNAPSHOT);
                out.extend_from_slice(&next_file_id.to_le_bytes());
                out.extend_from_slice(&next_group_id.to_le_bytes());
                out.extend_from_slice(&generation.to_le_bytes());
                out.extend_from_slice(&next_seq.to_le_bytes());
                out.extend_from_slice(&(files.len() as u32).to_le_bytes());
                for f in files {
                    f.encode(&mut out);
                }
            }
            Record::AddFile(meta) => {
                out.push(TAG_ADD_FILE);
                meta.encode(&mut out);
            }
            Record::RemoveFile(id) => {
                out.push(TAG_REMOVE_FILE);
                out.extend_from_slice(&id.to_le_bytes());
            }
            Record::SealGeneration(generation) => {
                out.push(TAG_SEAL_GENERATION);
                out.extend_from_slice(&generation.to_le_bytes());
            }
        }
        out
    }

    fn decode(payload: &[u8]) -> Result<Record> {
        if payload.is_empty() {
            return Err(Error::Corruption("manifest: empty record".into()));
        }
        let mut r = &payload[1..];
        match payload[0] {
            TAG_SNAPSHOT => {
                let next_file_id = take_u64(&mut r)?;
                let next_group_id = take_u64(&mut r)?;
                let generation = take_u64(&mut r)?;
                let next_seq = take_u64(&mut r)?;
                let count = take_u32(&mut r)?;
                let mut files = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    files.push(FileMeta::decode(&mut r)?);
                }
                Ok(Record::Snapshot {
                    files,
                    next_file_id,
                    next_group_id,
                    generation,
                    next_seq,
                })
            }
            TAG_ADD_FILE => Ok(Record::AddFile(FileMeta::decode(&mut r)?)),
            TAG_REMOVE_FILE => Ok(Record::RemoveFile(take_u64(&mut r)?)),
            TAG_SEAL_GENERATION => Ok(Record::SealGeneration(take_u64(&mut r)?)),
            t => Err(Error::Corruption(format!("manifest: bad tag {t}"))),
        }
    }
}

pub fn current_path(dir: &Path) -> PathBuf {
    dir.join("CURRENT")
}

pub fn manifest_path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("MANIFEST-{number:06}"))
}

/// Result of loading a manifest.
pub struct LoadedManifest {
    pub state: VersionState,
    pub manifest_number: u64,
    /// Byte offset just past the last valid record.
    pub valid_len: u64,
    /// True when the on-disk file has bytes beyond `valid_len`, i.e. the
    /// tail is corrupt or truncated (incomplete manifest).
    pub corrupt_tail: bool,
}

/// Locates the newest manifest via CURRENT, falling back to the highest
/// MANIFEST-* number on disk when CURRENT is missing or unreadable.
pub fn locate(dir: &Path) -> Result<Option<u64>> {
    if let Ok(s) = fs::read_to_string(current_path(dir))
        && let Ok(n) = s.trim().parse::<u64>()
        && manifest_path(dir, n).exists()
    {
        return Ok(Some(n));
    }
    let mut best: Option<u64> = None;
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        if let Some(rest) = name.strip_prefix("MANIFEST-")
            && let Ok(n) = rest.parse::<u64>()
        {
            best = Some(best.map_or(n, |b| b.max(n)));
        }
    }
    Ok(best)
}

/// Reads and verifies all records; stops at the first corrupt or truncated
/// frame and reports the valid prefix length.
pub fn load(dir: &Path, number: u64) -> Result<LoadedManifest> {
    let path = manifest_path(dir, number);
    let mut buf = Vec::new();
    File::open(&path)?.read_to_end(&mut buf)?;
    let mut state = VersionState::new();
    let mut pos = 0usize;
    let mut corrupt_tail = false;
    while pos < buf.len() {
        if pos + 8 > buf.len() {
            corrupt_tail = true;
            break;
        }
        let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
        if pos + 8 + len > buf.len() {
            corrupt_tail = true;
            break;
        }
        let payload = &buf[pos + 8..pos + 8 + len];
        if crc32c(payload) != crc {
            corrupt_tail = true;
            break;
        }
        match Record::decode(payload) {
            Ok(rec) => state.apply(&rec),
            Err(_) => {
                corrupt_tail = true;
                break;
            }
        }
        pos += 8 + len;
    }
    Ok(LoadedManifest {
        state,
        manifest_number: number,
        valid_len: pos as u64,
        corrupt_tail,
    })
}

/// Truncates a manifest file to its valid prefix after quarantine handling,
/// so the next open starts from a clean log.
pub fn truncate_to(dir: &Path, number: u64, len: u64) -> Result<()> {
    let f = OpenOptions::new()
        .write(true)
        .open(manifest_path(dir, number))?;
    f.set_len(len)?;
    f.sync_all()?;
    Ok(())
}

/// Appends records to the current manifest; each append is fsynced.
pub struct ManifestWriter {
    file: File,
    pub number: u64,
}

impl ManifestWriter {
    pub fn create(dir: &Path, number: u64) -> Result<Self> {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(manifest_path(dir, number))?;
        fs::write(current_path(dir), number.to_string())?;
        Ok(ManifestWriter { file, number })
    }

    pub fn open_append(dir: &Path, number: u64) -> Result<Self> {
        let file = OpenOptions::new()
            .append(true)
            .open(manifest_path(dir, number))?;
        Ok(ManifestWriter { file, number })
    }

    pub fn append(&mut self, record: &Record) -> Result<()> {
        let payload = record.encode();
        let mut frame = Vec::with_capacity(payload.len() + 8);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32c(&payload).to_le_bytes());
        frame.extend_from_slice(&payload);
        self.file.write_all(&frame)?;
        self.file.sync_all()?;
        Ok(())
    }

    pub fn snapshot(&mut self, state: &VersionState) -> Result<()> {
        self.append(&Record::Snapshot {
            files: state.live.values().cloned().collect(),
            next_file_id: state.next_file_id,
            next_group_id: state.next_group_id,
            generation: state.generation,
            next_seq: state.next_seq,
        })
    }
}
