//! The LSM database handle: memtable + WAL + tiered SST files, with all
//! durable state transitions journaled through the manifest.

use crate::Result;
use crate::manifest::{ManifestWriter, Record, VersionState};
use crate::memtable::Memtable;
use crate::sst::{FileMeta, SstReader, SstWriter, sst_path};
use crate::wal::{WalWriter, wal_path};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct DbOptions {
    /// Flush the memtable once it exceeds this many approximate bytes.
    pub memtable_flush_bytes: usize,
    /// Number of already-flushed WAL generations to retain as recovery
    /// slack, in addition to the active WAL.
    pub wal_retention: usize,
}

impl Default for DbOptions {
    fn default() -> Self {
        DbOptions {
            memtable_flush_bytes: 1 << 20,
            wal_retention: 1,
        }
    }
}

pub struct Db {
    pub(crate) dir: PathBuf,
    pub(crate) mem: Memtable,
    pub(crate) wal: WalWriter,
    pub(crate) state: VersionState,
    pub(crate) manifest: ManifestWriter,
    pub(crate) opts: DbOptions,
    /// WAL ids still on disk, oldest first; the last is the active one.
    pub(crate) retained_wals: Vec<u64>,
}

impl Db {
    /// Creates a brand-new database in `dir` (must not contain a manifest).
    pub fn create(dir: &Path, opts: DbOptions) -> Result<Db> {
        fs::create_dir_all(dir)?;
        let state = VersionState::new();
        let mut manifest = ManifestWriter::create(dir, 1)?;
        manifest.snapshot(&state)?;
        let wal = WalWriter::create(dir, 1)?;
        Ok(Db {
            dir: dir.to_path_buf(),
            mem: Memtable::new(),
            wal,
            state,
            manifest,
            opts,
            retained_wals: vec![1],
        })
    }

    pub(crate) fn from_parts(
        dir: PathBuf,
        mem: Memtable,
        wal: WalWriter,
        state: VersionState,
        manifest: ManifestWriter,
        opts: DbOptions,
        retained_wals: Vec<u64>,
    ) -> Db {
        Db {
            dir,
            mem,
            wal,
            state,
            manifest,
            opts,
            retained_wals,
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.write(key, Some(value))
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.write(key, None)
    }

    fn write(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let seq = self.state.next_seq;
        self.state.next_seq += 1;
        self.wal.append(seq, key, value)?;
        self.mem.put(key.to_vec(), seq, value.map(|v| v.to_vec()));
        if self.mem.approx_bytes() >= self.opts.memtable_flush_bytes {
            self.flush()?;
        }
        Ok(())
    }

    /// Point lookup: memtable first, then live SSTs; highest sequence wins.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut best: Option<(u64, Option<Vec<u8>>)> = self.mem.get(key);
        for meta in self.state.live.values() {
            if key < meta.min_key.as_slice() || key > meta.max_key.as_slice() {
                continue;
            }
            let reader = SstReader::open(&sst_path(&self.dir, meta.file_id), meta.file_id)?;
            for (k, seq, v) in reader.read_all()? {
                if k == key && best.as_ref().is_none_or(|(s, _)| seq > *s) {
                    best = Some((seq, v));
                }
            }
        }
        Ok(best.and_then(|(_, v)| v))
    }

    pub fn live_files(&self) -> Vec<FileMeta> {
        self.state.live.values().cloned().collect()
    }

    pub fn generation(&self) -> u64 {
        self.state.generation
    }

    /// Flushes the memtable into a new L0 SST (a new file group and
    /// generation), journals it, then rotates and prunes WALs.
    pub fn flush(&mut self) -> Result<()> {
        if self.mem.is_empty() {
            return Ok(());
        }
        let file_id = self.state.next_file_id;
        let group_id = self.state.next_group_id;
        let generation = self.state.generation + 1;
        let mut writer = SstWriter::create(&self.dir, file_id, group_id, generation, 0)?;
        for (key, (seq, value)) in self.mem.iter() {
            writer.add(key, *seq, value.as_deref())?;
        }
        let meta = writer.finish()?;
        self.state.next_file_id += 1;
        self.state.next_group_id += 1;
        self.state.generation = generation;
        self.state.live.insert(file_id, meta.clone());
        self.manifest.append(&Record::SealGeneration(generation))?;
        self.manifest.append(&Record::AddFile(meta))?;
        self.mem = Memtable::new();
        self.rotate_wal()?;
        Ok(())
    }

    /// Merges all live files into a single L1 file, resolving duplicates by
    /// sequence number and dropping tombstones.
    pub fn compact_all(&mut self) -> Result<()> {
        self.flush()?;
        if self.state.live.len() <= 1 {
            return Ok(());
        }
        let mut merged: std::collections::BTreeMap<Vec<u8>, (u64, Option<Vec<u8>>)> =
            std::collections::BTreeMap::new();
        let old: Vec<FileMeta> = self.state.live.values().cloned().collect();
        for meta in &old {
            let reader = SstReader::open(&sst_path(&self.dir, meta.file_id), meta.file_id)?;
            for (key, seq, value) in reader.read_all()? {
                match merged.get(&key) {
                    Some((s, _)) if *s > seq => {}
                    _ => {
                        merged.insert(key, (seq, value));
                    }
                }
            }
        }
        let file_id = self.state.next_file_id;
        let group_id = self.state.next_group_id;
        let generation = self.state.generation + 1;
        let mut writer = SstWriter::create(&self.dir, file_id, group_id, generation, 1)?;
        for (key, (seq, value)) in &merged {
            if value.is_some() {
                writer.add(key, *seq, value.as_deref())?;
            }
        }
        let meta = writer.finish()?;
        self.state.next_file_id += 1;
        self.state.next_group_id += 1;
        self.state.generation = generation;
        for m in &old {
            self.state.live.remove(&m.file_id);
            self.manifest.append(&Record::RemoveFile(m.file_id))?;
        }
        self.state.live.insert(file_id, meta.clone());
        self.manifest.append(&Record::SealGeneration(generation))?;
        self.manifest.append(&Record::AddFile(meta))?;
        for m in &old {
            let _ = fs::remove_file(sst_path(&self.dir, m.file_id));
        }
        Ok(())
    }

    fn rotate_wal(&mut self) -> Result<()> {
        let new_id = self.state.next_file_id;
        self.state.next_file_id += 1;
        self.wal = WalWriter::create(&self.dir, new_id)?;
        self.retained_wals.push(new_id);
        while self.retained_wals.len() > self.opts.wal_retention + 1 {
            let old = self.retained_wals.remove(0);
            let _ = fs::remove_file(wal_path(&self.dir, old));
        }
        Ok(())
    }

    /// Clean shutdown: flush remaining memtable and snapshot the manifest.
    pub fn close(mut self) -> Result<()> {
        self.flush()?;
        self.manifest.snapshot(&self.state)?;
        Ok(())
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

/// Lists SST file ids present in a directory.
pub fn list_sst_files(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        if let Some(stem) = name.strip_suffix(".sst")
            && let Ok(id) = stem.parse::<u64>()
        {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

/// Lists WAL file ids present in a directory, oldest first.
pub fn list_wal_files(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        if let Some(stem) = name.strip_suffix(".wal")
            && let Ok(id) = stem.parse::<u64>()
        {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}
