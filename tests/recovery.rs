//! Fault-injection tests for the recovery open flow.

use lsm_recovery::crc::crc32c;
use lsm_recovery::db::{Db, DbOptions};
use lsm_recovery::recovery::{OpenMode, RecoveryOptions, recover};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static DIR_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let base = std::env::var_os("LSM_TEST_TMP")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/test-tmp"));
    let dir = base.join(format!(
        "lsm-recovery-test-{}-{}-{}",
        std::process::id(),
        tag,
        n
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn test_db_opts() -> DbOptions {
    DbOptions {
        memtable_flush_bytes: 4096,
        wal_retention: 1,
    }
}

fn test_recovery_opts() -> RecoveryOptions {
    RecoveryOptions {
        db: test_db_opts(),
        max_recovery_time: Duration::from_secs(20 * 60),
        max_threads: 4,
        min_concurrency_ratio: 0.5,
        max_disk_amplification: 1.2,
    }
}

fn manifest_len(dir: &Path) -> u64 {
    fs::metadata(dir.join("MANIFEST-000001")).unwrap().len()
}

fn truncate_manifest(dir: &Path, len: u64) {
    let f = fs::OpenOptions::new()
        .write(true)
        .open(dir.join("MANIFEST-000001"))
        .unwrap();
    f.set_len(len).unwrap();
}

fn append_garbage(dir: &Path, path: &str) {
    use std::io::Write;
    let mut f = fs::OpenOptions::new()
        .append(true)
        .open(dir.join(path))
        .unwrap();
    f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03])
        .unwrap();
}

fn flip_byte(path: &Path, offset: u64) {
    use std::io::{Read, Seek, SeekFrom, Write};
    let mut f = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    f.seek(SeekFrom::Start(offset)).unwrap();
    let mut b = [0u8; 1];
    f.read_exact(&mut b).unwrap();
    b[0] ^= 0xFF;
    f.seek(SeekFrom::Start(offset)).unwrap();
    f.write_all(&b).unwrap();
}

struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

#[test]
fn normal_open_replays_wal_after_crash() {
    let dir = temp_dir("wal");
    let mut db = Db::create(&dir, test_db_opts()).unwrap();
    for i in 0..50 {
        db.put(
            format!("key-{i:03}").as_bytes(),
            format!("val-{i}").as_bytes(),
        )
        .unwrap();
    }
    drop(db); // crash: no close, no flush

    let (db, report) = recover(&dir, OpenMode::Normal, &test_recovery_opts()).unwrap();
    assert_eq!(report.wal_records_replayed, 50);
    assert!(report.quarantined_groups.is_empty());
    for i in 0..50 {
        assert_eq!(
            db.get(format!("key-{i:03}").as_bytes()).unwrap(),
            Some(format!("val-{i}").into_bytes())
        );
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn model_test_zero_missed_keys_zero_query_errors_within_budgets() {
    let dir = temp_dir("model");
    let mut rng = XorShift(0x9E37_79B9_7F4A_7C15);
    let mut db = Db::create(&dir, test_db_opts()).unwrap();
    let mut model: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    let keyspace = 300u32;

    // Random committed workload with periodic flushes and compactions.
    for op in 0..2000u64 {
        let key = format!("user-{:04}", rng.next() % keyspace as u64).into_bytes();
        if rng.next().is_multiple_of(5) {
            db.delete(&key).unwrap();
            model.insert(key, None);
        } else {
            let val = format!("payload-{}-{}", op, rng.next()).into_bytes();
            db.put(&key, &val).unwrap();
            model.insert(key, Some(val));
        }
        if op % 137 == 0 {
            db.flush().unwrap();
        }
        if op % 601 == 0 {
            db.compact_all().unwrap();
        }
    }
    drop(db); // crash: no clean close

    // Fault: incomplete manifest — truncate at a random byte, leave garbage.
    let len = manifest_len(&dir);
    let cut = rng.next() % (len + 1);
    truncate_manifest(&dir, cut);
    append_garbage(&dir, "MANIFEST-000001");

    let opts = test_recovery_opts();
    let (mut db, report) = recover(&dir, OpenMode::Normal, &opts).unwrap();

    // Budget: recovery time, concurrency floor, disk amplification.
    assert!(report.elapsed <= opts.max_recovery_time);
    let hw = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let floor = ((opts.max_threads.min(hw).max(1)) as f64 * opts.min_concurrency_ratio).ceil();
    assert!(
        report.threads_used as f64 >= floor,
        "concurrency {} below floor {}",
        report.threads_used,
        floor
    );
    assert!(
        report.disk_amplification <= opts.max_disk_amplification,
        "disk amplification {} exceeds {}",
        report.disk_amplification,
        opts.max_disk_amplification
    );

    // Zero missed committed keys, zero query errors: every key ever written
    // must read back exactly as the model says.
    let mut queries = 0u64;
    for i in 0..keyspace {
        let key = format!("user-{i:04}").into_bytes();
        let expect = model.get(&key).cloned().unwrap_or(None);
        let got = db.get(&key).unwrap(); // any Err here is a query error
        assert_eq!(got, expect, "key {:?} mismatch after recovery", key);
        queries += 1;
    }
    assert_eq!(queries, keyspace as u64);

    // The database keeps working after recovery.
    for i in 0..50 {
        db.put(format!("post-{i}").as_bytes(), b"ok").unwrap();
    }
    db.flush().unwrap();
    for i in 0..50 {
        assert_eq!(
            db.get(format!("post-{i}").as_bytes()).unwrap(),
            Some(b"ok".to_vec())
        );
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn incomplete_manifest_quarantines_only_affected_groups() {
    let dir = temp_dir("tail");
    let mut db = Db::create(&dir, test_db_opts()).unwrap();
    // Group 1: flushed and fully journaled.
    for i in 0..100 {
        db.put(format!("a-{i:03}").as_bytes(), b"va").unwrap();
    }
    db.flush().unwrap();
    let manifest_len_after_group1 = manifest_len(&dir);
    let group1_files: Vec<u64> = db.live_files().iter().map(|m| m.file_id).collect();
    // Group 2: journaled after the truncation point -> becomes orphaned.
    for i in 0..100 {
        db.put(format!("b-{i:03}").as_bytes(), b"vb").unwrap();
    }
    db.flush().unwrap();
    let group2_group = db.live_files().iter().map(|m| m.group_id).max().unwrap();
    // Unflushed tail, only in the WAL.
    for i in 0..10 {
        db.put(format!("c-{i:03}").as_bytes(), b"vc").unwrap();
    }
    drop(db); // crash

    // Incomplete manifest: lose the tail holding group 2's edits, then leave
    // torn garbage at the end.
    truncate_manifest(&dir, manifest_len_after_group1);
    append_garbage(&dir, "MANIFEST-000001");

    let (db, report) = recover(&dir, OpenMode::Normal, &test_recovery_opts()).unwrap();
    assert!(report.manifest_corrupt_tail);
    // Only group 2 is quarantined; group 1's files are untouched.
    assert_eq!(report.quarantined_groups, vec![group2_group]);
    for fid in &group1_files {
        assert!(!report.quarantined_files.contains(fid));
    }
    // Zero missed committed keys, zero query errors across all three groups.
    for i in 0..100 {
        assert_eq!(
            db.get(format!("a-{i:03}").as_bytes()).unwrap(),
            Some(b"va".to_vec())
        );
        assert_eq!(
            db.get(format!("b-{i:03}").as_bytes()).unwrap(),
            Some(b"vb".to_vec())
        );
    }
    for i in 0..10 {
        assert_eq!(
            db.get(format!("c-{i:03}").as_bytes()).unwrap(),
            Some(b"vc".to_vec())
        );
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn rebuild_manifest_mode_recovers_everything() {
    let dir = temp_dir("rebuild");
    let mut db = Db::create(&dir, test_db_opts()).unwrap();
    for batch in 0..3 {
        for i in 0..80 {
            db.put(
                format!("k{batch}-{i:03}").as_bytes(),
                format!("v{batch}-{i}").as_bytes(),
            )
            .unwrap();
        }
        db.flush().unwrap();
    }
    db.close().unwrap();

    // Destroy the manifest entirely.
    fs::remove_file(dir.join("CURRENT")).unwrap();
    fs::remove_file(dir.join("MANIFEST-000001")).unwrap();

    let (db, report) = recover(&dir, OpenMode::RebuildManifest, &test_recovery_opts()).unwrap();
    assert!(report.quarantined_groups.is_empty());
    for batch in 0..3 {
        for i in 0..80 {
            assert_eq!(
                db.get(format!("k{batch}-{i:03}").as_bytes()).unwrap(),
                Some(format!("v{batch}-{i}").into_bytes())
            );
        }
    }
    // A fresh manifest exists and a second open works in Normal mode.
    assert!(dir.join("CURRENT").exists());
    drop(db);
    let (db, _) = recover(&dir, OpenMode::Normal, &test_recovery_opts()).unwrap();
    assert_eq!(db.get(b"k1-000").unwrap(), Some(b"v1-0".to_vec()));
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn verify_generations_detects_tampered_file() {
    let dir = temp_dir("gen");
    let mut db = Db::create(&dir, test_db_opts()).unwrap();
    for i in 0..60 {
        db.put(format!("g-{i:03}").as_bytes(), b"vg").unwrap();
    }
    db.flush().unwrap();
    let meta = db.live_files()[0].clone();
    let sst = dir.join(format!("{:06}.sst", meta.file_id));
    db.close().unwrap();

    // Tamper: bump the on-disk generation, fixing the footer checksum so
    // only generation cross-checking (not CRC) can catch it.
    let mut bytes = fs::read(&sst).unwrap();
    let n = bytes.len();
    let footer_len = u64::from_le_bytes(bytes[n - 16..n - 8].try_into().unwrap()) as usize;
    let footer_start = n - 16 - footer_len;
    let gen_off = footer_start + 24; // after entry_count + min_seq + max_seq
    let generation = u64::from_le_bytes(bytes[gen_off..gen_off + 8].try_into().unwrap());
    bytes[gen_off..gen_off + 8].copy_from_slice(&(generation + 7).to_le_bytes());
    let crc = crc32c(&bytes[footer_start..footer_start + footer_len - 4]);
    bytes[footer_start + footer_len - 4..footer_start + footer_len]
        .copy_from_slice(&crc.to_le_bytes());
    fs::write(&sst, &bytes).unwrap();

    let (db, report) = recover(&dir, OpenMode::VerifyGenerations, &test_recovery_opts()).unwrap();
    assert_eq!(report.quarantined_groups, vec![meta.group_id]);
    // Data repaired: zero missed keys despite the generation mismatch.
    for i in 0..60 {
        assert_eq!(
            db.get(format!("g-{i:03}").as_bytes()).unwrap(),
            Some(b"vg".to_vec())
        );
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn corrupt_sst_fully_recovered_via_wal_slack() {
    let dir = temp_dir("sst");
    let mut db = Db::create(&dir, test_db_opts()).unwrap();
    for i in 0..80 {
        db.put(format!("s-{i:03}").as_bytes(), format!("vs-{i}").as_bytes())
            .unwrap();
    }
    db.flush().unwrap(); // group 1 on disk; its WAL retained as slack
    for i in 0..20 {
        db.put(format!("t-{i:03}").as_bytes(), b"vt").unwrap();
    }
    let sst = dir.join("000001.sst");
    drop(db); // crash

    // Corrupt the SST body at 60% so a plain prefix read loses entries.
    let len = fs::metadata(&sst).unwrap().len();
    flip_byte(&sst, len * 3 / 5);

    let (db, report) = recover(&dir, OpenMode::Normal, &test_recovery_opts()).unwrap();
    assert_eq!(report.quarantined_groups, vec![1]);
    // Zero missed committed keys: SST prefix repair + WAL window replay.
    for i in 0..80 {
        assert_eq!(
            db.get(format!("s-{i:03}").as_bytes()).unwrap(),
            Some(format!("vs-{i}").into_bytes())
        );
    }
    for i in 0..20 {
        assert_eq!(
            db.get(format!("t-{i:03}").as_bytes()).unwrap(),
            Some(b"vt".to_vec())
        );
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn clean_open_quarantines_nothing() {
    let dir = temp_dir("clean");
    let mut db = Db::create(&dir, test_db_opts()).unwrap();
    for i in 0..200 {
        db.put(format!("k{i:04}").as_bytes(), b"v").unwrap();
    }
    db.flush().unwrap();
    db.close().unwrap();

    let (db, report) = recover(&dir, OpenMode::Normal, &test_recovery_opts()).unwrap();
    assert!(report.quarantined_groups.is_empty());
    assert!(!report.manifest_corrupt_tail);
    assert_eq!(report.repaired_entries, 0);
    for i in 0..200 {
        assert_eq!(
            db.get(format!("k{i:04}").as_bytes()).unwrap(),
            Some(b"v".to_vec())
        );
    }
    fs::remove_dir_all(&dir).unwrap();
}
