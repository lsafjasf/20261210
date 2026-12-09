//! LSM storage engine with a recovery-focused open flow.
//!
//! Open modes:
//! - [`recovery::OpenMode::Normal`]: replay manifest, quarantine file groups
//!   referenced only by a corrupt/incomplete manifest tail.
//! - [`recovery::OpenMode::RebuildManifest`]: rebuild the manifest from SST
//!   footers found on disk.
//! - [`recovery::OpenMode::VerifyGenerations`]: cross-check on-disk file
//!   generations against the manifest and quarantine mismatching groups.
//!
//! Guarantees enforced by the recovery flow:
//! - zero missed committed keys (quarantined data is repaired, not dropped);
//! - zero query errors after a successful open;
//! - recovery bounded by configurable time / concurrency / disk-amplification
//!   budgets (defaults: 20 min, >= 50% of configured threads, <= 1.2x writes).

pub mod crc;
pub mod db;
pub mod manifest;
pub mod memtable;
pub mod recovery;
pub mod sst;
pub mod wal;

use std::io;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Corruption(String),
    BudgetExceeded(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Io(e) => write!(f, "io error: {e}"),
            Error::Corruption(m) => write!(f, "corruption: {m}"),
            Error::BudgetExceeded(m) => write!(f, "recovery budget exceeded: {m}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, Error>;
