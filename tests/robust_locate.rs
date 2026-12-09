use sparse_index::{Entry, SparseIndex};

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

/// Builds a stream combining out-of-order, missing, and duplicate entries.
/// `corrupt_blocks` lists block ids whose first entry gets corrupted.
fn make_stream(n: u64, block_size: usize, seed: u64, corrupt_blocks: &[usize]) -> Vec<Entry> {
    let mut rng = Lcg(seed);
    let mut entries: Vec<Entry> = Vec::new();
    for key in 0..n {
        if key % 13 == 0 {
            continue;
        }
        entries.push(Entry::new(key, key.wrapping_mul(7)));
        if key % 11 == 0 {
            entries.push(Entry::new(key, key.wrapping_mul(7).wrapping_add(1)));
        }
    }
    let window = 3 * block_size;
    for chunk in entries.chunks_mut(window) {
        for i in (1..chunk.len()).rev() {
            let j = (rng.next() as usize) % (i + 1);
            chunk.swap(i, j);
        }
    }
    for &b in corrupt_blocks {
        let idx = b * block_size;
        if idx < entries.len() {
            entries[idx].value ^= 0xDEAD_BEEF;
        }
    }
    entries
}

#[test]
fn robust_locate_matches_ground_truth_under_combined_disorder() {
    let block_size = 16;
    let entries = make_stream(2_000, block_size, 42, &[3, 17, 40]);
    let index = SparseIndex::build_robust(&entries, block_size);
    for key in 0..2_200u64 {
        let got = index.locate_robust(key).blocks;
        let want = index.healthy_blocks_containing(key);
        assert_eq!(got, want, "key {key}");
        for &b in &got {
            assert!(index.is_healthy(b), "corrupt block hit for key {key}");
        }
    }
}

#[test]
fn duplicates_across_blocks_are_all_returned() {
    let block_size = 4;
    let mut entries = Vec::new();
    for blk in 0..6u64 {
        for i in 0..block_size as u64 {
            entries.push(Entry::new(blk * 100 + i, blk));
        }
    }
    entries[0] = Entry::new(777, 1);
    entries[2 * block_size] = Entry::new(777, 2);
    entries[5 * block_size] = Entry::new(777, 3);
    let index = SparseIndex::build_robust(&entries, block_size);
    let got = index.locate_robust(777).blocks;
    assert_eq!(got, vec![0, 2, 5]);
}

#[test]
fn missing_keys_return_empty() {
    let entries: Vec<Entry> = (0..500u64)
        .filter(|k| k % 3 != 0)
        .map(|k| Entry::new(k, k))
        .collect();
    let index = SparseIndex::build_robust(&entries, 8);
    for key in (0..500u64).filter(|k| k % 3 == 0) {
        assert!(index.locate_robust(key).blocks.is_empty(), "key {key}");
    }
    assert!(index.locate_robust(10_000).blocks.is_empty());
}

#[test]
fn corrupt_blocks_never_hit_but_healthy_copies_still_found() {
    let block_size = 4;
    let mut entries = Vec::new();
    for blk in 0..4u64 {
        for i in 0..block_size as u64 {
            entries.push(Entry::new(blk * 10 + i, blk));
        }
    }
    entries[block_size] = Entry::new(55, 1);
    entries[3 * block_size] = Entry::new(55, 2);
    entries[3 * block_size].value ^= 1;
    let index = SparseIndex::build_robust(&entries, block_size);
    assert!(!index.is_healthy(3));
    assert_eq!(index.locate_robust(55).blocks, vec![1]);
}

#[test]
fn locate_is_deterministic_across_builds_and_calls() {
    let entries = make_stream(1_500, 16, 7, &[5]);
    let idx_a = SparseIndex::build_robust(&entries, 16);
    let idx_b = SparseIndex::build_robust(&entries, 16);
    for key in [0u64, 10, 11, 500, 999, 1_499, 9_999] {
        let first = idx_a.locate_robust(key);
        let second = idx_a.locate_robust(key);
        let other = idx_b.locate_robust(key);
        assert_eq!(first, second);
        assert_eq!(first, other);
        let mut sorted = first.blocks.clone();
        sorted.sort_unstable();
        assert_eq!(first.blocks, sorted, "block list must be sorted");
    }
}
