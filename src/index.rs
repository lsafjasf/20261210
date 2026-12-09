use crate::entry::Entry;

#[derive(Clone, Debug)]
pub struct BlockMeta {
    pub block_id: u32,
    pub min_key: u64,
    pub max_key: u64,
    pub count: u32,
    pub healthy: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocateOutcome {
    pub blocks: Vec<u32>,
    pub meta_scanned: usize,
    pub entries_scanned: usize,
}

pub struct SparseIndex {
    metas: Vec<BlockMeta>,
    blocks: Vec<Vec<Entry>>,
    prefix_max: Vec<u64>,
    probes: usize,
}

fn ceil_log2(n: usize) -> usize {
    let mut p = 0;
    let mut v = 1;
    while v < n {
        v <<= 1;
        p += 1;
    }
    p.max(1)
}

impl SparseIndex {
    pub fn build_robust(entries: &[Entry], block_size: usize) -> Self {
        Self::build(entries, block_size, true)
    }

    pub fn build_baseline(entries: &[Entry], block_size: usize) -> Self {
        Self::build(entries, block_size, false)
    }

    fn build(entries: &[Entry], block_size: usize, robust: bool) -> Self {
        assert!(block_size > 0, "block_size must be positive");
        let mut blocks: Vec<Vec<Entry>> = Vec::with_capacity(entries.len() / block_size + 1);
        let mut metas: Vec<BlockMeta> = Vec::with_capacity(entries.len() / block_size + 1);
        for chunk in entries.chunks(block_size) {
            let block_id = blocks.len() as u32;
            let mut min_key = u64::MAX;
            let mut max_key = 0u64;
            let mut healthy = true;
            let mut checksum = 0u64;
            for e in chunk {
                min_key = min_key.min(e.key);
                max_key = max_key.max(e.key);
                let tag = crate::entry::make_tag(e.key, e.value);
                checksum ^= tag;
                if robust && tag != e.tag {
                    healthy = false;
                }
            }
            let _ = checksum;
            metas.push(BlockMeta {
                block_id,
                min_key,
                max_key,
                count: chunk.len() as u32,
                healthy: if robust { healthy } else { true },
            });
            blocks.push(chunk.to_vec());
        }
        metas.sort_by_key(|m| (m.min_key, m.block_id));
        let prefix_max: Vec<u64> = if robust {
            let mut pm = Vec::with_capacity(metas.len());
            let mut run = 0u64;
            for m in &metas {
                run = run.max(m.max_key);
                pm.push(run);
            }
            pm
        } else {
            Vec::new()
        };
        let probes = ceil_log2(metas.len());
        SparseIndex {
            metas,
            blocks,
            prefix_max,
            probes,
        }
    }

    pub fn block_count(&self) -> usize {
        self.metas.len()
    }

    pub fn index_bytes(&self) -> usize {
        self.metas.len() * std::mem::size_of::<BlockMeta>()
            + self.prefix_max.len() * std::mem::size_of::<u64>()
    }

    pub fn data_bytes(&self) -> usize {
        self.blocks
            .iter()
            .map(|b| b.len() * std::mem::size_of::<Entry>())
            .sum()
    }

    pub fn locate_robust(&self, key: u64) -> LocateOutcome {
        let mut out = LocateOutcome::default();
        if self.metas.is_empty() {
            return out;
        }
        let pos = self.metas.partition_point(|m| m.min_key <= key);
        out.meta_scanned += self.probes;
        let mut j = pos;
        while j > 0 {
            j -= 1;
            if self.prefix_max[j] < key {
                break;
            }
            out.meta_scanned += 1;
            let m = &self.metas[j];
            if m.max_key < key || !m.healthy {
                continue;
            }
            let data = &self.blocks[m.block_id as usize];
            out.entries_scanned += data.len();
            if data.iter().any(|e| e.key == key) {
                out.blocks.push(m.block_id);
            }
        }
        out.blocks.sort_unstable();
        out
    }

    pub fn locate_baseline(&self, key: u64) -> LocateOutcome {
        let mut out = LocateOutcome::default();
        if self.metas.is_empty() {
            return out;
        }
        out.meta_scanned += self.probes;
        let pos = self.metas.partition_point(|m| m.min_key <= key);
        if pos == 0 {
            return out;
        }
        let m = &self.metas[pos - 1];
        out.blocks.push(m.block_id);
        out
    }

    pub fn healthy_blocks_containing(&self, key: u64) -> Vec<u32> {
        let mut hits = Vec::new();
        for m in &self.metas {
            if !m.healthy {
                continue;
            }
            if self.blocks[m.block_id as usize]
                .iter()
                .any(|e| e.key == key)
            {
                hits.push(m.block_id);
            }
        }
        hits.sort_unstable();
        hits
    }

    pub fn is_healthy(&self, block_id: u32) -> bool {
        self.metas
            .iter()
            .find(|m| m.block_id == block_id)
            .map(|m| m.healthy)
            .unwrap_or(false)
    }
}
