use sparse_index::{Entry, SparseIndex};
use std::time::Instant;

const N_KEYS: u64 = 4_000_000;
const BLOCK_SIZE: usize = 32;
const QUERIES: usize = 100_000;
const TRUTH_QUERIES: usize = 200;
const P99_LIMIT_MS: f64 = 100.0;
const SCAN_BUDGET: f64 = 1.15;
const THROUGHPUT_FLOOR: f64 = 0.90;
const MEMORY_LIMIT_BYTES: usize = 256 * 1024 * 1024;

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 11
    }
}

/// Stream combining out-of-order, missing, and duplicate entries, plus
/// corrupted blocks. Returns (flat entries, sample of present keys).
fn generate() -> (Vec<Entry>, Vec<u64>) {
    let n_blocks = (N_KEYS as usize) / BLOCK_SIZE;
    let mut rng = Lcg(0xC0FFEE);
    let mut blocks: Vec<Vec<Entry>> = (0..n_blocks).map(|_| Vec::new()).collect();
    let mut present_sample = Vec::new();
    for blk in 0..n_blocks {
        for i in 0..BLOCK_SIZE as u64 {
            let key = blk as u64 * BLOCK_SIZE as u64 + i;
            if key % 97 == 0 {
                continue; // missing
            }
            blocks[blk].push(Entry::new(key, key.wrapping_mul(31)));
            if key % 211 == 0 {
                let dst = (blk + 1).min(n_blocks - 1); // duplicate into next block
                blocks[dst].push(Entry::new(key, key.wrapping_mul(31).wrapping_add(1)));
            }
            if key % 37 == 0 {
                present_sample.push(key);
            }
        }
    }
    for block in blocks.iter_mut() {
        for i in (1..block.len()).rev() {
            let j = (rng.next() as usize) % (i + 1);
            block.swap(i, j);
        }
    }
    for b in (0..n_blocks.saturating_sub(1)).step_by(2) {
        let (lo, hi) = blocks.split_at_mut(b + 1);
        let a = &mut lo[b];
        let c = &mut hi[0];
        let swaps = (a.len() / 20).min(c.len());
        for k in 0..swaps {
            let alen = a.len();
            a.swap(alen - 1 - k, k);
            std::mem::swap(&mut a[k], &mut c[k]);
        }
    }
    for (b, block) in blocks.iter_mut().enumerate() {
        if b % 211 == 0 && !block.is_empty() {
            block[0].value ^= 0xFFFF_0000; // corrupted entry -> unhealthy block
        }
    }
    let entries: Vec<Entry> = blocks.into_iter().flatten().collect();
    (entries, present_sample)
}

fn main() {
    let (entries, present_sample) = generate();
    println!(
        "dataset: {} entries, block_size={}, blocks={}",
        entries.len(),
        BLOCK_SIZE,
        entries.len() / BLOCK_SIZE
    );

    let mut robust_build = std::time::Duration::MAX;
    let mut baseline_build = std::time::Duration::MAX;
    let mut robust = None;
    let mut baseline = None;
    for rep in 0..9 {
        if rep % 2 == 0 {
            let t = Instant::now();
            let idx = SparseIndex::build_robust(&entries, BLOCK_SIZE);
            robust_build = robust_build.min(t.elapsed());
            robust = Some(idx);
            let t = Instant::now();
            let idx2 = SparseIndex::build_baseline(&entries, BLOCK_SIZE);
            baseline_build = baseline_build.min(t.elapsed());
            baseline = Some(idx2);
        } else {
            let t = Instant::now();
            let idx2 = SparseIndex::build_baseline(&entries, BLOCK_SIZE);
            baseline_build = baseline_build.min(t.elapsed());
            baseline = Some(idx2);
            let t = Instant::now();
            let idx = SparseIndex::build_robust(&entries, BLOCK_SIZE);
            robust_build = robust_build.min(t.elapsed());
            robust = Some(idx);
        }
    }
    let robust = robust.unwrap();
    let baseline = baseline.unwrap();

    let mut failures: Vec<String> = Vec::new();

    // Correctness: zero corrupt hits, 100% healthy recall, exact match.
    let mut rng = Lcg(0xBEEF);
    for _ in 0..TRUTH_QUERIES {
        let key = present_sample[(rng.next() as usize) % present_sample.len()];
        let got = robust.locate_robust(key).blocks;
        let want = robust.healthy_blocks_containing(key);
        if got != want {
            failures.push(format!("key {key}: locate={got:?} truth={want:?}"));
        }
    }
    println!("correctness: {TRUTH_QUERIES} sampled keys verified against ground truth");

    // Latency p99 + scan volume over mixed queries.
    let mut durations = Vec::with_capacity(QUERIES);
    let mut robust_scan = 0usize;
    let mut baseline_scan = 0usize;
    for i in 0..QUERIES {
        let key = if i % 10 < 7 {
            present_sample[(rng.next() as usize) % present_sample.len()]
        } else {
            rng.next() % (N_KEYS + 1_000_000)
        };
        let t = Instant::now();
        let out = robust.locate_robust(key);
        durations.push(t.elapsed());
        robust_scan += out.meta_scanned;
        baseline_scan += baseline.locate_baseline(key).meta_scanned;
    }
    durations.sort();
    let p99 = durations[QUERIES * 99 / 100];
    let p99_ms = p99.as_secs_f64() * 1e3;
    let scan_ratio = robust_scan as f64 / baseline_scan as f64;
    println!(
        "locate p99: {p99_ms:.4} ms (limit {P99_LIMIT_MS} ms), scan ratio: {scan_ratio:.4} (budget {SCAN_BUDGET})"
    );
    if p99_ms > P99_LIMIT_MS {
        failures.push(format!("p99 {p99_ms:.4} ms exceeds {P99_LIMIT_MS} ms"));
    }
    if scan_ratio > SCAN_BUDGET {
        failures.push(format!("scan ratio {scan_ratio:.4} exceeds {SCAN_BUDGET}"));
    }

    // Build throughput.
    let n = entries.len() as f64;
    let robust_tps = n / robust_build.as_secs_f64();
    let baseline_tps = n / baseline_build.as_secs_f64();
    let tps_ratio = robust_tps / baseline_tps;
    println!(
        "build: robust {:.2} M entries/s, baseline {:.2} M entries/s, ratio {tps_ratio:.4} (floor {THROUGHPUT_FLOOR})",
        robust_tps / 1e6,
        baseline_tps / 1e6
    );
    if tps_ratio < THROUGHPUT_FLOOR {
        failures.push(format!(
            "build throughput ratio {tps_ratio:.4} below {THROUGHPUT_FLOOR}"
        ));
    }

    // Index memory.
    let index_bytes = robust.index_bytes();
    println!(
        "index memory: {:.2} MiB (limit 256 MiB), data: {:.2} MiB",
        index_bytes as f64 / 1048576.0,
        robust.data_bytes() as f64 / 1048576.0
    );
    if index_bytes > MEMORY_LIMIT_BYTES {
        failures.push(format!(
            "index memory {index_bytes} exceeds {MEMORY_LIMIT_BYTES}"
        ));
    }

    if failures.is_empty() {
        println!("ALL CONSTRAINTS SATISFIED");
    } else {
        for f in &failures {
            eprintln!("FAIL: {f}");
        }
        std::process::exit(1);
    }
}
