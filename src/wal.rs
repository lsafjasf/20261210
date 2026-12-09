//! Write-ahead log: CRC-framed records, replayed on open. A corrupt or
//! truncated tail stops replay at the last good record (the crash point).

use crate::crc::crc32c;
use crate::{Error, Result};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};

pub fn wal_path(dir: &Path, wal_id: u64) -> PathBuf {
    dir.join(format!("{wal_id:06}.wal"))
}

pub struct WalWriter {
    file: BufWriter<File>,
    pub id: u64,
    pub records: u64,
}

impl WalWriter {
    pub fn create(dir: &Path, id: u64) -> Result<Self> {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(wal_path(dir, id))?;
        Ok(WalWriter {
            file: BufWriter::new(file),
            id,
            records: 0,
        })
    }

    /// Appends one record and fsyncs: a successful return means committed.
    pub fn append(&mut self, seq: u64, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let mut payload = Vec::with_capacity(key.len() + value.map_or(0, |v| v.len()) + 16);
        payload.extend_from_slice(&seq.to_le_bytes());
        payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
        payload.extend_from_slice(key);
        match value {
            Some(v) => {
                payload.extend_from_slice(&(v.len() as u32).to_le_bytes());
                payload.extend_from_slice(v);
            }
            None => payload.extend_from_slice(&u32::MAX.to_le_bytes()),
        }
        let mut frame = Vec::with_capacity(payload.len() + 8);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32c(&payload).to_le_bytes());
        frame.extend_from_slice(&payload);
        self.file.write_all(&frame)?;
        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        self.records += 1;
        Ok(())
    }
}

pub struct WalReplay {
    pub records: Vec<(u64, Vec<u8>, Option<Vec<u8>>)>,
    /// True if replay stopped at a corrupt/truncated tail (normal after a
    /// crash; the tail was never committed).
    pub stopped_at_corruption: bool,
}

pub fn replay(path: &Path) -> Result<WalReplay> {
    let mut buf = Vec::new();
    File::open(path)?.read_to_end(&mut buf)?;
    let mut records = Vec::new();
    let mut pos = 0usize;
    let mut stopped = false;
    while pos + 8 <= buf.len() {
        let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
        if pos + 8 + len > buf.len() {
            stopped = true;
            break;
        }
        let payload = &buf[pos + 8..pos + 8 + len];
        if crc32c(payload) != crc {
            stopped = true;
            break;
        }
        let mut r = payload;
        let seq = crate::sst::take_u64(&mut r)?;
        let key = crate::sst::take_bytes(&mut r)?;
        let vlen = crate::sst::take_u32(&mut r)?;
        let value = if vlen == u32::MAX {
            None
        } else {
            if r.len() < vlen as usize {
                return Err(Error::Corruption("wal: short value".into()));
            }
            let (h, _) = r.split_at(vlen as usize);
            Some(h.to_vec())
        };
        records.push((seq, key, value));
        pos += 8 + len;
    }
    if pos < buf.len() && pos + 8 > buf.len() {
        stopped = true;
    }
    Ok(WalReplay {
        records,
        stopped_at_corruption: stopped,
    })
}
