const TAG_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: u64,
    pub value: u64,
    pub tag: u64,
}

pub fn make_tag(key: u64, value: u64) -> u64 {
    let mut z = key
        .wrapping_mul(0xBF58_476D_1CE4_E5B9)
        .wrapping_add(TAG_SEED);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    let mut w = value.wrapping_add(z);
    w = (w ^ (w >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    w = (w ^ (w >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    w ^ (w >> 31)
}

impl Entry {
    pub fn new(key: u64, value: u64) -> Self {
        Entry {
            key,
            value,
            tag: make_tag(key, value),
        }
    }

    pub fn well_formed(&self) -> bool {
        self.tag == make_tag(self.key, self.value)
    }
}
