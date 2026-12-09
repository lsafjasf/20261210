//! Recovery-focused open flow.
//!
//! Pipeline: load version state (mode-dependent) -> verify every live file
//! in parallel -> quarantine only the affected file groups -> repair
//! quarantined data back into the live set -> replay retained WALs ->
//! finalize the manifest -> check time/concurrency/disk budgets.
//!
//! An incomplete (corrupt-tail) manifest never blocks the whole database:
//! the valid prefix opens normally and only the file groups referenced
//! exclusively by the lost tail (detected as on-disk orphans) are
//! quarantined and repaired.

use crate::db::{Db, DbOptions, list_sst_files, list_wal_files};
use crate::manifest::{self, ManifestWriter, Record, VersionState};
use crate::memtable::Memtable;
use crate::sst::{Entry, FileMeta, SstReader, SstWriter, sst_path};
use crate::wal::{self, WalWriter};
use crate::{Error, Result};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    /// Replay the manifest; quarantine groups touched by a corrupt tail.
    Normal,
    /// Ignore any manifest; rebuild version state from SST footers.
    RebuildManifest,
    /// Normal open plus strict on-disk vs. manifest generation checks.
    VerifyGenerations,
}

#[derive(Debug, Clone)]
pub struct RecoveryOptions {
    pub db: DbOptions,
    /// Hard limit for the whole recovery pipeline. Default 20 minutes.
    pub max_recovery_time: Duration,
    /// Requested upper bound on recovery worker threads.
    pub max_threads: usize,
    /// Recovery may degrade to this fraction of the requested concurrency
    /// (default 0.5: a 50% reduction is tolerated).
    pub min_concurrency_ratio: f64,
    /// Maximum allowed ratio of recovery bytes written to bytes recovered
    /// (default 1.2: at most 20% disk amplification).
    pub max_disk_amplification: f64,
}

impl Default for RecoveryOptions {
    fn default() -> Self {
        RecoveryOptions {
            db: DbOptions::default(),
            max_recovery_time: Duration::from_secs(20 * 60),
            max_threads: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4),
            min_concurrency_ratio: 0.5,
            max_disk_amplification: 1.2,
        }
    }
}

#[derive(Debug, Default)]
pub struct RecoveryReport {
    pub manifest_corrupt_tail: bool,
    pub quarantined_groups: Vec<u64>,
    pub quarantined_files: Vec<u64>,
    pub repaired_entries: u64,
    pub wal_records_replayed: u64,
    pub elapsed: Duration,
    pub threads_used: usize,
    pub bytes_recovered: u64,
    pub bytes_written: u64,
    pub disk_amplification: f64,
}

const QUARANTINE_DIR: &str = "quarantine";

pub fn recover(dir: &Path, mode: OpenMode, opts: &RecoveryOptions) -> Result<(Db, RecoveryReport)> {
    let start = Instant::now();
    let mut report = RecoveryReport::default();
    let hw = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let threads = opts.max_threads.clamp(1, hw);
    report.threads_used = threads;

    // Phase 1: load version state according to the open mode.
    let mut loaded = load_state(dir, mode, &mut report)?;

    // Phase 2: verify every live file (integrity; plus on-disk generation
    // vs. manifest in VerifyGenerations mode). Failures quarantine the group.
    let live_items: Vec<FileMeta> = loaded.state.live.values().cloned().collect();
    let failed = verify_files(
        dir,
        &live_items,
        mode == OpenMode::VerifyGenerations,
        threads,
    );
    for gid in failed {
        loaded.quarantine_groups.insert(gid);
    }

    // Phase 3: quarantine affected groups only; everything else stays live.
    let quarantine_dir = dir.join(QUARANTINE_DIR);
    let mut quarantined: Vec<(u64, PathBuf)> = Vec::new();
    // Seq windows of quarantined files: retained WAL records falling inside
    // are re-applied so a damaged SST is fully covered by its WAL slack.
    let mut repair_windows: Vec<(u64, u64)> = Vec::new();
    if !loaded.quarantine_groups.is_empty() || !loaded.orphans.is_empty() {
        fs::create_dir_all(&quarantine_dir)?;
    }
    let live_ids: Vec<u64> = loaded.state.live.keys().copied().collect();
    for fid in &live_ids {
        let meta = loaded.state.live[fid].clone();
        if loaded.quarantine_groups.contains(&meta.group_id) {
            let src = sst_path(dir, meta.file_id);
            if src.exists() {
                let dst = quarantine_dir.join(format!("{:06}.sst", meta.file_id));
                fs::rename(&src, &dst)?;
                quarantined.push((meta.file_id, dst));
            }
            repair_windows.push((meta.min_seq, meta.max_seq));
            loaded.state.live.remove(fid);
            loaded.removed_live.push(meta);
        }
    }
    // Orphan files (referenced only by the lost manifest tail, or unknown).
    for (fid, gid, window) in loaded.orphans.drain(..) {
        let src = sst_path(dir, fid);
        if src.exists() {
            let dst = quarantine_dir.join(format!("{fid:06}.sst"));
            fs::rename(&src, &dst)?;
            quarantined.push((fid, dst));
        }
        if let Some(window) = window {
            repair_windows.push(window);
        }
        loaded.quarantine_groups.insert(gid);
    }
    report.quarantined_groups = loaded.quarantine_groups.iter().copied().collect();
    report.quarantined_files = quarantined.iter().map(|(id, _)| *id).collect();
    report.bytes_recovered = quarantined
        .iter()
        .filter_map(|(_, p)| fs::metadata(p).ok())
        .map(|m| m.len())
        .sum();

    // Keep id allocation clear of every file id ever seen on disk.
    for (fid, _) in &quarantined {
        loaded.state.next_file_id = loaded.state.next_file_id.max(fid + 1);
    }

    // Phase 4: repair quarantined files in parallel and re-ingest their
    // valid entries as a new SST. Nothing readable is ever dropped, which
    // is what keeps missed committed keys at zero.
    let repair_mem = repair_files(&quarantined, threads);
    let mut repaired_meta: Option<FileMeta> = None;
    if !repair_mem.is_empty() {
        report.repaired_entries = repair_mem.len() as u64;
        let file_id = loaded.state.next_file_id;
        let group_id = loaded.state.next_group_id;
        let generation = loaded.state.generation + 1;
        let mut w = SstWriter::create(dir, file_id, group_id, generation, 0)?;
        for (key, (seq, value)) in repair_mem.iter() {
            w.add(key, *seq, value.as_deref())?;
        }
        let meta = w.finish()?;
        report.bytes_written += meta.file_size;
        loaded.state.next_file_id += 1;
        loaded.state.next_group_id += 1;
        loaded.state.generation = generation;
        loaded.state.live.insert(file_id, meta.clone());
        repaired_meta = Some(meta);
    }

    // Phase 5: replay retained WALs. Apply records at or beyond next_seq
    // (never flushed) plus records inside quarantined seq windows (their
    // SSTs may be damaged; put_max makes re-application idempotent).
    let wal_ids = list_wal_files(dir)?;
    let mut mem = Memtable::new();
    let mut max_applied_seq = 0u64;
    for wid in &wal_ids {
        let path = wal::wal_path(dir, *wid);
        let replay = wal::replay(&path)?;
        let mut applied_here = false;
        for (seq, key, value) in replay.records {
            let in_window = repair_windows
                .iter()
                .any(|(lo, hi)| seq >= *lo && seq <= *hi);
            if seq >= loaded.state.next_seq || in_window {
                mem.put_max(key, seq, value);
                max_applied_seq = max_applied_seq.max(seq);
                report.wal_records_replayed += 1;
                applied_here = true;
            }
        }
        if applied_here {
            report.bytes_recovered += fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        }
    }
    if max_applied_seq > 0 {
        loaded.state.next_seq = max_applied_seq + 1;
    }

    // Phase 6: finalize the manifest so the recovered state is durable.
    let manifest = match mode {
        OpenMode::RebuildManifest => {
            let number = manifest::locate(dir)?.map(|n| n + 1).unwrap_or(1);
            let mut w = ManifestWriter::create(dir, number)?;
            w.snapshot(&loaded.state)?;
            w
        }
        _ => {
            let number = loaded
                .manifest_number
                .expect("normal modes load a manifest");
            let mut w = ManifestWriter::open_append(dir, number)?;
            for meta in &loaded.removed_live {
                w.append(&Record::RemoveFile(meta.file_id))?;
            }
            if let Some(meta) = &repaired_meta {
                w.append(&Record::SealGeneration(meta.generation))?;
                w.append(&Record::AddFile(meta.clone()))?;
            }
            w.snapshot(&loaded.state)?;
            w
        }
    };

    // Phase 7: assemble the Db and flush replayed WAL records so old WALs
    // become prunable; the flush is journaled like any other. The new WAL
    // id must clear every existing WAL and SST id.
    let max_wal_id = wal_ids.iter().copied().max().unwrap_or(0);
    let active_wal_id = loaded.state.next_file_id.max(max_wal_id + 1);
    loaded.state.next_file_id = active_wal_id + 1;
    let active_wal = WalWriter::create(dir, active_wal_id)?;
    let mut retained: Vec<u64> = wal_ids;
    retained.push(active_wal_id);
    let mut db = Db::from_parts(
        dir.to_path_buf(),
        mem,
        active_wal,
        loaded.state,
        manifest,
        opts.db.clone(),
        retained,
    );
    if !db.mem.is_empty() {
        db.flush()?;
        report.bytes_written += db.live_files().last().map(|m| m.file_size).unwrap_or(0);
    }

    // Phase 8: budget verification.
    report.elapsed = start.elapsed();
    report.disk_amplification = if report.bytes_recovered == 0 {
        0.0
    } else {
        report.bytes_written as f64 / report.bytes_recovered as f64
    };
    if report.elapsed > opts.max_recovery_time {
        return Err(Error::BudgetExceeded(format!(
            "recovery took {:?}, limit {:?}",
            report.elapsed, opts.max_recovery_time
        )));
    }
    let min_threads =
        ((opts.max_threads.min(hw).max(1)) as f64 * opts.min_concurrency_ratio).ceil() as usize;
    if report.threads_used < min_threads {
        return Err(Error::BudgetExceeded(format!(
            "recovery concurrency {} below floor {}",
            report.threads_used, min_threads
        )));
    }
    if report.disk_amplification > opts.max_disk_amplification {
        return Err(Error::BudgetExceeded(format!(
            "disk amplification {:.3} above limit {:.3}",
            report.disk_amplification, opts.max_disk_amplification
        )));
    }
    Ok((db, report))
}

/// An orphan SST: (file_id, group_id, seq window when the footer is readable).
type Orphan = (u64, u64, Option<(u64, u64)>);

struct LoadedState {
    state: VersionState,
    manifest_number: Option<u64>,
    /// On-disk SST files not referenced by the valid manifest prefix.
    orphans: Vec<Orphan>,
    quarantine_groups: BTreeSet<u64>,
    removed_live: Vec<FileMeta>,
}

fn load_state(dir: &Path, mode: OpenMode, report: &mut RecoveryReport) -> Result<LoadedState> {
    match mode {
        OpenMode::RebuildManifest => load_state_rebuild(dir),
        _ => load_state_from_manifest(dir, report),
    }
}

fn load_state_from_manifest(dir: &Path, report: &mut RecoveryReport) -> Result<LoadedState> {
    let number = manifest::locate(dir)?.ok_or_else(|| {
        Error::Corruption("no manifest found; open with OpenMode::RebuildManifest".into())
    })?;
    let loaded = manifest::load(dir, number)?;
    report.manifest_corrupt_tail = loaded.corrupt_tail;
    if loaded.corrupt_tail {
        // Drop the incomplete tail so future appends start clean. Groups
        // referenced only by the tail show up as orphans below.
        manifest::truncate_to(dir, number, loaded.valid_len)?;
    }
    let state = loaded.state;
    let mut orphans = Vec::new();
    for fid in list_sst_files(dir)? {
        if !state.live.contains_key(&fid) {
            match SstReader::open(&sst_path(dir, fid), fid) {
                Ok(r) => {
                    let m = &r.meta;
                    orphans.push((fid, m.group_id, Some((m.min_seq, m.max_seq))));
                }
                Err(_) => orphans.push((fid, u64::MAX - fid, None)),
            }
        }
    }
    Ok(LoadedState {
        state,
        manifest_number: Some(number),
        orphans,
        quarantine_groups: BTreeSet::new(),
        removed_live: Vec::new(),
    })
}

fn load_state_rebuild(dir: &Path) -> Result<LoadedState> {
    let mut state = VersionState::new();
    let mut orphans = Vec::new();
    for fid in list_sst_files(dir)? {
        match SstReader::open(&sst_path(dir, fid), fid) {
            Ok(reader) => {
                let meta = reader.meta;
                state.next_file_id = state.next_file_id.max(fid + 1);
                state.next_group_id = state.next_group_id.max(meta.group_id + 1);
                state.generation = state.generation.max(meta.generation);
                state.next_seq = state.next_seq.max(meta.max_seq + 1);
                state.live.insert(fid, meta);
            }
            Err(_) => orphans.push((fid, u64::MAX - fid, None)),
        }
    }
    Ok(LoadedState {
        state,
        manifest_number: None,
        orphans,
        quarantine_groups: BTreeSet::new(),
        removed_live: Vec::new(),
    })
}

/// Verifies live files in parallel. Returns the group ids that failed.
fn verify_files(
    dir: &Path,
    items: &[FileMeta],
    check_generations: bool,
    threads: usize,
) -> BTreeSet<u64> {
    let failed = Mutex::new(BTreeSet::new());
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..threads.max(1) {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= items.len() {
                        break;
                    }
                    let meta = &items[i];
                    if !verify_one(dir, meta, check_generations) {
                        failed.lock().unwrap().insert(meta.group_id);
                    }
                }
            });
        }
    });
    failed.into_inner().unwrap()
}

fn verify_one(dir: &Path, meta: &FileMeta, check_generations: bool) -> bool {
    let path = sst_path(dir, meta.file_id);
    let reader = match SstReader::open(&path, meta.file_id) {
        Ok(r) => r,
        Err(_) => return false,
    };
    if reader.meta.file_size != meta.file_size
        || reader.meta.entry_count != meta.entry_count
        || reader.meta.min_seq != meta.min_seq
        || reader.meta.max_seq != meta.max_seq
    {
        return false;
    }
    if check_generations
        && (reader.meta.generation != meta.generation || reader.meta.group_id != meta.group_id)
    {
        return false;
    }
    match reader.read_all() {
        Ok(entries) => entries.len() as u64 == meta.entry_count,
        Err(_) => false,
    }
}

/// Reads quarantined files in parallel and merges every valid entry by
/// (key, max seq) into a repair memtable.
fn repair_files(quarantined: &[(u64, PathBuf)], threads: usize) -> Memtable {
    let results: Vec<Mutex<Vec<Entry>>> =
        quarantined.iter().map(|_| Mutex::new(Vec::new())).collect();
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..threads.max(1) {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= quarantined.len() {
                        break;
                    }
                    let (fid, path) = &quarantined[i];
                    let entries = SstReader::for_repair(path, *fid)
                        .and_then(|r| r.read_valid_prefix())
                        .map(|(entries, _)| entries)
                        .unwrap_or_default();
                    *results[i].lock().unwrap() = entries;
                }
            });
        }
    });
    let mut mem = Memtable::new();
    for slot in &results {
        for (key, seq, value) in slot.lock().unwrap().drain(..) {
            mem.put_max(key, seq, value);
        }
    }
    mem
}
