//! Sparse index with a robust locate mode.
//!
//! The robust mode tolerates out-of-order, missing, and duplicate entries:
//! block selection is deterministic, corrupt blocks are never returned, and
//! every healthy block containing the key is returned.

pub mod entry;
pub mod index;

pub use entry::Entry;
pub use index::{BlockMeta, LocateOutcome, SparseIndex};
