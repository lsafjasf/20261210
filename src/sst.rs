//! Sorted string table files: CRC-framed entries plus a checksummed footer
//! carrying the file's generation and flush-group identity.

use crate::crc::crc32c;
use crate::{Error, Result};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const SST_MAGIC: u64 = 0x4C53_4D5F_5353_5431; // "LSM_SST1"
pub const TOMBSTONE: u32 = u32::MAX;
const TRAILER_LEN: u64 = 16; // footer_len u64 + magic u64

/// Metadata describing one SST file; stored in the manifest and derivable
/// from the on-disk footer (used by manifest rebuild).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    pub file_id: u64,
    pub group_id: u64,
    pub generation: u64,
    pub level: u32,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub entry_count: u64,
    pub min_seq: u64,
    pub max_seq: u64,
    pub file_size: u64,
}

impl FileMeta {
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.file_id.to_le_bytes());
        out.extend_from_slice(&self.group_id.to_le_bytes());
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.level.to_le_bytes());
        put_bytes(out, &self.min_key);
        put_bytes(out, &self.max_key);
        out.extend_from_slice(&self.entry_count.to_le_bytes());
        out.extend_from_slice(&self.min_seq.to_le_bytes());
        out.extend_from_slice(&self.max_seq.to_le_bytes());
        out.extend_from_slice(&self.file_size.to_le_bytes());
    }

    pub fn decode(r: &mut &[u8]) -> Result<Self> {
        Ok(FileMeta {
            file_id: take_u64(r)?,
            group_id: take_u64(r)?,
            generation: take_u64(r)?,
            level: take_u32(r)?,
            min_key: take_bytes(r)?,
            max_key: take_bytes(r)?,
            entry_count: take_u64(r)?,
            min_seq: take_u64(r)?,
            max_seq: take_u64(r)?,
            file_size: take_u64(r)?,
        })
    }
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

pub(crate) fn take_u32(r: &mut &[u8]) -> Result<u32> {
    if r.len() < 4 {
        return Err(Error::Corruption("short u32".into()));
    }
    let (h, t) = r.split_at(4);
    *r = t;
    Ok(u32::from_le_bytes(h.try_into().unwrap()))
}

pub(crate) fn take_u64(r: &mut &[u8]) -> Result<u64> {
    if r.len() < 8 {
        return Err(Error::Corruption("short u64".into()));
    }
    let (h, t) = r.split_at(8);
    *r = t;
    Ok(u64::from_le_bytes(h.try_into().unwrap()))
}

pub(crate) fn take_bytes(r: &mut &[u8]) -> Result<Vec<u8>> {
    let n = take_u32(r)? as usize;
    if r.len() < n {
        return Err(Error::Corruption("short bytes".into()));
    }
    let (h, t) = r.split_at(n);
    *r = t;
    Ok(h.to_vec())
}

pub fn sst_path(dir: &Path, file_id: u64) -> PathBuf {
    dir.join(format!("{file_id:06}.sst"))
}

/// A decoded entry: (key, sequence number, value or tombstone).
pub type Entry = (Vec<u8>, u64, Option<Vec<u8>>);

/// Writes a sorted run of entries to a new SST file.
pub struct SstWriter {
    file: File,
    path: PathBuf,
    file_id: u64,
    group_id: u64,
    generation: u64,
    level: u32,
    entry_count: u64,
    min_seq: u64,
    max_seq: u64,
    min_key: Option<Vec<u8>>,
    max_key: Option<Vec<u8>>,
    written: u64,
}

impl SstWriter {
    pub fn create(
        dir: &Path,
        file_id: u64,
        group_id: u64,
        generation: u64,
        level: u32,
    ) -> Result<Self> {
        let path = sst_path(dir, file_id);
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        Ok(SstWriter {
            file,
            path,
            file_id,
            group_id,
            generation,
            level,
            entry_count: 0,
            min_seq: u64::MAX,
            max_seq: 0,
            min_key: None,
            max_key: None,
            written: 0,
        })
    }

    /// Entries must be added in ascending key order.
    pub fn add(&mut self, key: &[u8], seq: u64, value: Option<&[u8]>) -> Result<()> {
        let mut buf = Vec::with_capacity(key.len() + value.map_or(0, |v| v.len()) + 24);
        buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
        buf.extend_from_slice(key);
        let vlen = value.map_or(TOMBSTONE, |v| v.len() as u32);
        buf.extend_from_slice(&vlen.to_le_bytes());
        if let Some(v) = value {
            buf.extend_from_slice(v);
        }
        buf.extend_from_slice(&seq.to_le_bytes());
        let crc = crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        self.file.write_all(&buf)?;
        self.written += buf.len() as u64;
        self.entry_count += 1;
        self.min_seq = self.min_seq.min(seq);
        self.max_seq = self.max_seq.max(seq);
        if self.min_key.is_none() {
            self.min_key = Some(key.to_vec());
        }
        self.max_key = Some(key.to_vec());
        Ok(())
    }

    /// Finalizes the file (footer + trailer) and fsyncs.
    pub fn finish(mut self) -> Result<FileMeta> {
        let mut footer = Vec::new();
        footer.extend_from_slice(&self.entry_count.to_le_bytes());
        footer.extend_from_slice(&self.min_seq.to_le_bytes());
        footer.extend_from_slice(&self.max_seq.to_le_bytes());
        footer.extend_from_slice(&self.generation.to_le_bytes());
        footer.extend_from_slice(&self.group_id.to_le_bytes());
        footer.extend_from_slice(&self.level.to_le_bytes());
        put_bytes(&mut footer, self.min_key.as_deref().unwrap_or(&[]));
        put_bytes(&mut footer, self.max_key.as_deref().unwrap_or(&[]));
        let fcrc = crc32c(&footer);
        footer.extend_from_slice(&fcrc.to_le_bytes());
        self.file.write_all(&footer)?;
        self.written += footer.len() as u64;
        self.file.write_all(&(footer.len() as u64).to_le_bytes())?;
        self.file.write_all(&SST_MAGIC.to_le_bytes())?;
        self.written += TRAILER_LEN;
        self.file.sync_all()?;
        Ok(FileMeta {
            file_id: self.file_id,
            group_id: self.group_id,
            generation: self.generation,
            level: self.level,
            min_key: self.min_key.unwrap_or_default(),
            max_key: self.max_key.unwrap_or_default(),
            entry_count: self.entry_count,
            min_seq: if self.entry_count == 0 {
                0
            } else {
                self.min_seq
            },
            max_seq: self.max_seq,
            file_size: self.written,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Reads and verifies an SST file.
pub struct SstReader {
    path: PathBuf,
    pub meta: FileMeta,
    data_len: u64,
}

impl SstReader {
    /// Opens the file and verifies footer magic + checksum. `file_id` is the
    /// id implied by the file name.
    pub fn open(path: &Path, file_id: u64) -> Result<Self> {
        let mut f = File::open(path)?;
        let size = f.metadata()?.len();
        if size < TRAILER_LEN {
            return Err(Error::Corruption(format!("{}: too small", path.display())));
        }
        f.seek(SeekFrom::End(-(TRAILER_LEN as i64)))?;
        let mut trailer = [0u8; TRAILER_LEN as usize];
        f.read_exact(&mut trailer)?;
        let footer_len = u64::from_le_bytes(trailer[0..8].try_into().unwrap());
        let magic = u64::from_le_bytes(trailer[8..16].try_into().unwrap());
        if magic != SST_MAGIC {
            return Err(Error::Corruption(format!("{}: bad magic", path.display())));
        }
        if footer_len + TRAILER_LEN > size {
            return Err(Error::Corruption(format!(
                "{}: bad footer len",
                path.display()
            )));
        }
        let data_len = size - TRAILER_LEN - footer_len;
        f.seek(SeekFrom::Start(data_len))?;
        let mut footer = vec![0u8; footer_len as usize];
        f.read_exact(&mut footer)?;
        if footer.len() < 4 {
            return Err(Error::Corruption(format!(
                "{}: short footer",
                path.display()
            )));
        }
        let (body, crc_bytes) = footer.split_at(footer.len() - 4);
        let expect = u32::from_le_bytes(crc_bytes.try_into().unwrap());
        if crc32c(body) != expect {
            return Err(Error::Corruption(format!("{}: footer crc", path.display())));
        }
        let mut r = body;
        let meta = FileMeta {
            file_id,
            entry_count: take_u64(&mut r)?,
            min_seq: take_u64(&mut r)?,
            max_seq: take_u64(&mut r)?,
            generation: take_u64(&mut r)?,
            group_id: take_u64(&mut r)?,
            level: take_u32(&mut r)?,
            min_key: take_bytes(&mut r)?,
            max_key: take_bytes(&mut r)?,
            file_size: size,
        };
        Ok(SstReader {
            path: path.to_path_buf(),
            meta,
            data_len,
        })
    }

    /// Reads every entry, failing on the first checksum/structure error.
    pub fn read_all(&self) -> Result<Vec<Entry>> {
        let (entries, corrupted) = self.read_valid_prefix()?;
        if corrupted {
            return Err(Error::Corruption(format!(
                "{}: entry checksum failure",
                self.path.display()
            )));
        }
        Ok(entries)
    }

    /// Opens a file for repair: uses the verified footer when possible,
    /// otherwise falls back to scanning the whole file for self-framed
    /// entries (the unparseable tail simply ends the valid prefix).
    pub fn for_repair(path: &Path, file_id: u64) -> Result<Self> {
        if let Ok(reader) = SstReader::open(path, file_id) {
            return Ok(reader);
        }
        let size = File::open(path)?.metadata()?.len();
        Ok(SstReader {
            path: path.to_path_buf(),
            meta: FileMeta {
                file_id,
                group_id: 0,
                generation: 0,
                level: 0,
                min_key: Vec::new(),
                max_key: Vec::new(),
                entry_count: 0,
                min_seq: 0,
                max_seq: 0,
                file_size: size,
            },
            data_len: size,
        })
    }

    /// Reads entries until the first corrupt/truncated record. Returns the
    /// valid prefix plus a flag telling whether corruption was seen. Used by
    /// repair so a damaged file still yields its intact entries.
    pub fn read_valid_prefix(&self) -> Result<(Vec<Entry>, bool)> {
        let f = File::open(&self.path)?;
        let mut r = BufReader::new(f).take(self.data_len);
        let mut out = Vec::new();
        loop {
            let mut len_buf = [0u8; 4];
            let got = read_up_to(&mut r, &mut len_buf)?;
            if got == 0 {
                break; // clean EOF at record boundary
            }
            if got < 4 {
                return Ok((out, true)); // truncated length field
            }
            let klen = u32::from_le_bytes(len_buf) as usize;
            // Upper bound sanity: a record cannot exceed the remaining data.
            if klen as u64 > self.data_len {
                return Ok((out, true));
            }
            let mut rec = Vec::with_capacity(klen + 16);
            rec.extend_from_slice(&len_buf);
            let mut rest = vec![0u8; klen + 4]; // key + vlen
            if r.read_exact(&mut rest).is_err() {
                return Ok((out, true));
            }
            rec.extend_from_slice(&rest);
            let vlen = u32::from_le_bytes(rest[klen..klen + 4].try_into().unwrap());
            let vbytes = if vlen == TOMBSTONE { 0 } else { vlen as usize };
            if vbytes as u64 > self.data_len {
                return Ok((out, true));
            }
            let mut tail = vec![0u8; vbytes + 8 + 4]; // value + seq + crc
            if r.read_exact(&mut tail).is_err() {
                return Ok((out, true));
            }
            rec.extend_from_slice(&tail);
            let (body, crc_bytes) = rec.split_at(rec.len() - 4);
            let expect = u32::from_le_bytes(crc_bytes.try_into().unwrap());
            if crc32c(body) != expect {
                return Ok((out, true));
            }
            let key = rec[4..4 + klen].to_vec();
            let value = if vlen == TOMBSTONE {
                None
            } else {
                Some(rec[8 + klen..8 + klen + vbytes].to_vec())
            };
            let seq_off = rec.len() - 12;
            let seq = u64::from_le_bytes(rec[seq_off..seq_off + 8].try_into().unwrap());
            out.push((key, seq, value));
        }
        Ok((out, false))
    }
}

fn read_up_to(r: &mut impl Read, buf: &mut [u8]) -> Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(m) => n += m,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(n)
}
