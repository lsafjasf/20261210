use std::collections::BTreeMap;

/// In-memory sorted buffer. Value of `None` is a tombstone.
#[derive(Default)]
pub struct Memtable {
    map: BTreeMap<Vec<u8>, (u64, Option<Vec<u8>>)>,
    bytes: usize,
}

impl Memtable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&mut self, key: Vec<u8>, seq: u64, value: Option<Vec<u8>>) {
        self.bytes += key.len() + value.as_ref().map_or(0, |v| v.len()) + 16;
        self.map.insert(key, (seq, value));
    }

    /// Inserts only when `seq` is newer than any existing entry for the key.
    /// Used by repair/replay where the same key may arrive from several files.
    pub fn put_max(&mut self, key: Vec<u8>, seq: u64, value: Option<Vec<u8>>) {
        if let Some((existing, _)) = self.map.get(&key)
            && *existing > seq
        {
            return;
        }
        self.put(key, seq, value);
    }

    pub fn get(&self, key: &[u8]) -> Option<(u64, Option<Vec<u8>>)> {
        self.map.get(key).cloned()
    }

    pub fn approx_bytes(&self) -> usize {
        self.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &(u64, Option<Vec<u8>>))> {
        self.map.iter()
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }
}
