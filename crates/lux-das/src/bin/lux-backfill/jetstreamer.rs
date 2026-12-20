//! Adapted from Anza Jetstreamer firehose 0.8.1 (ce2f3678), MIT.
//! See LICENSE-JETSTREAMER. SlotRangesIndex, RawNode and dataframe traversal
//! specialized to a bounded in-memory slot, with CID and link-order checks.
use crate::transaction;
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    io::{Error, Result},
};

fn bad() -> Error {
    Error::other("invalid Old Faithful slot or CAR node")
}
fn check(ok: bool) -> Result<()> {
    if ok { Ok(()) } else { Err(bad()) }
}

pub fn range(records: &[u8], index: usize) -> Result<Option<(u64, u32)>> {
    let pos = index.checked_mul(12).ok_or_else(bad)?;
    let record = records
        .get(pos..)
        .and_then(|b| b.get(..12))
        .ok_or_else(bad)?;
    let offset = u64::from_le_bytes(record[..8].try_into().unwrap());
    let length = u32::from_le_bytes(record[8..12].try_into().unwrap());
    if length == 0 {
        return Ok(None);
    }
    check(offset > 0 && offset.checked_add(u64::from(length)).is_some())?;
    Ok(Some((offset, length)))
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        self.0.split_off(..n).ok_or_else(bad)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn read_uvarint(&mut self) -> Result<u64> {
        let mut x = 0u64;
        let mut s = 0;
        for i in 0..10 {
            let b = self.byte()?;
            if b < 0x80 {
                if i == 9 && b > 1 {
                    return Err(bad());
                }
                return Ok(x | ((b as u64) << s));
            }
            x |= ((b & 0x7f) as u64) << s;
            s += 7;
        }
        Err(bad())
    }
    fn section(&mut self) -> Result<(&'a [u8], Reader<'a>)> {
        let n = usize::try_from(self.read_uvarint()?).map_err(|_| bad())?;
        let mut node = Reader(self.take(n)?);
        // Only CIDv1, DAG-CBOR and SHA2-256 are used by the mainnet CARs.
        check(
            node.read_uvarint()? == 1
                && node.read_uvarint()? == 0x71
                && node.read_uvarint()? == 0x12
                && node.read_uvarint()? == 32,
        )?;
        let digest = node.take(32)?;
        check(Sha256::digest(node.0)[..] == *digest)?;
        Ok((digest, node))
    }
    fn arg(&mut self, tag: u8) -> Result<u64> {
        let b = self.byte()?;
        check(b >> 5 == tag)?;
        let n = b & 31;
        match n {
            0..=23 => Ok(n.into()),
            24..=27 => {
                let mut out = [0; 8];
                let len = 1 << (n - 24);
                out[8 - len..].copy_from_slice(self.take(len)?);
                Ok(u64::from_be_bytes(out))
            }
            _ => Err(bad()),
        }
    }
    fn num(&mut self) -> Result<u64> {
        self.arg(0)
    }
    fn maybe(&mut self) -> Result<Option<u64>> {
        if self.0.first() == Some(&0xf6) {
            self.byte()?;
            return Ok(None);
        }
        if self.0.first().is_some_and(|b| b >> 5 == 1) {
            return Ok(Some(!self.arg(1)?));
        }
        self.num().map(Some)
    }
    fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = usize::try_from(self.arg(2)?).map_err(|_| bad())?;
        self.take(n)
    }
    fn array(&mut self) -> Result<usize> {
        let n = usize::try_from(self.arg(4)?).map_err(|_| bad())?;
        check(n <= self.0.len())?;
        Ok(n)
    }
    fn skip(&mut self, depth: u8) -> Result<()> {
        check(depth > 0)?;
        match self.0.first().ok_or_else(bad)? >> 5 {
            0 | 1 | 7 => {
                self.maybe()?;
            }
            2 => {
                self.bytes()?;
            }
            4 => {
                for _ in 0..self.array()? {
                    self.skip(depth - 1)?;
                }
            }
            6 => {
                self.arg(6)?;
                self.skip(depth - 1)?;
            }
            _ => return Err(bad()),
        }
        Ok(())
    }
    fn link(&mut self) -> Result<&'a [u8]> {
        check(self.arg(6)? == 42)?;
        let b = self.bytes()?;
        check(b.len() == 37 && b[..5] == [0, 1, 0x71, 0x12, 32])?;
        Ok(&b[5..])
    }
    fn links(&mut self, expected: &mut Vec<&[u8]>) -> Result<()> {
        check(self.array()? == expected.len())?;
        for cid in expected.drain(..) {
            check(self.link()? == cid)?;
        }
        Ok(())
    }
    fn frame(&mut self) -> Result<Frame<'a>> {
        let n = self.array()?;
        check(self.num()? == 6)?;
        self.frame_tail(n)
    }
    fn frame_tail(&mut self, n: usize) -> Result<Frame<'a>> {
        check(matches!(n, 5 | 6))?;
        let hash = self.maybe()?;
        let index = self.maybe()?;
        let total = self.maybe()?;
        let data = self.bytes()?;
        let mut next = Vec::new();
        if n == 6 && self.0.first() == Some(&0xf6) {
            self.byte()?;
        } else if n == 6 {
            let count = self.array()?;
            check(count <= 4096)?;
            for _ in 0..count {
                next.push(self.link()?);
            }
        }
        Ok(Frame {
            hash,
            index,
            total,
            data,
            next,
        })
    }
}
struct Frame<'a> {
    hash: Option<u64>,
    index: Option<u64>,
    total: Option<u64>,
    data: &'a [u8],
    next: Vec<&'a [u8]>,
}
type Frames<'a> = HashMap<&'a [u8], Frame<'a>>;

impl<'a> Frame<'a> {
    fn join(&self, frames: &Frames<'a>) -> Result<Cow<'a, [u8]>> {
        let mut data = Cow::Borrowed(self.data);
        let mut visited = HashSet::new();
        let mut next_arr = self.next.as_slice();
        while !next_arr.is_empty() {
            let mut next_segment = &[][..];
            for next_cid in next_arr {
                check(visited.insert(*next_cid))?;
                let frame = frames.get(next_cid).ok_or_else(bad)?;
                check(frame.index.is_none_or(|n| n == visited.len() as u64))?;
                check(data.len() + frame.data.len() <= 2 * 1024 * 1024)?;
                data.to_mut().extend_from_slice(frame.data);
                next_segment = &frame.next;
            }
            next_arr = next_segment;
        }
        check(self.total.is_none_or(|n| n == 1 + visited.len() as u64))?;
        if let Some(h) = self.hash {
            check(checksum(&data, h))?;
        }
        Ok(data)
    }
}

// Jetstreamer accepts Go's ISO CRC64 and the earlier FNV-1a checksum.
fn checksum(data: &[u8], h: u64) -> bool {
    let mut crc = !0u64;
    let mut fnv = 0xcbf29ce484222325u64;
    for &b in data {
        fnv = (fnv ^ u64::from(b)).wrapping_mul(0x100000001b3);
        crc ^= u64::from(b);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0xd800000000000000 } else { 0 };
        }
    }
    !crc == h || fnv == h
}

pub fn decode(slot: u64, bytes: &[u8], jsonl: &mut Vec<u8>) -> Result<u64> {
    let mut stream = Reader(bytes);
    let mut frames = Frames::new();
    let mut transactions = Vec::new();
    let mut entries = Vec::new();
    let mut count = 0;
    let mut block = false;
    let (mut nodes, mut links, mut frame_bytes) = (0, 0, 0);
    while !stream.0.is_empty() {
        nodes += 1;
        check(nodes <= 131_072)?;
        let (cid, mut r) = stream.section()?;
        let n = r.array()?;
        let kind = r.num()?;
        check(n > 0 && (!block || matches!(kind, 3 | 4)))?;
        match kind {
            0 => {
                check(matches!(n, 4 | 5))?;
                let raw = r.frame()?;
                let meta = r.frame()?;
                check(r.num()? == slot)?;
                if n == 5 {
                    r.maybe()?;
                }
                if let Some(tx) =
                    transaction::project(slot, &raw.join(&frames)?, &meta.join(&frames)?)?
                {
                    serde_json::to_writer(&mut *jsonl, &tx)?;
                    jsonl.push(b'\n');
                    if jsonl.len() > 8 * 1024 * 1024 {
                        return Err(Error::other("reduce archive batch size"));
                    }
                }
                transactions.push(cid);
                count += 1;
            }
            1 => {
                check(n == 4)?;
                r.num()?;
                check(r.bytes()?.len() == 32)?;
                r.links(&mut transactions)?;
                entries.push(cid);
            }
            2 => {
                check(matches!(n, 5 | 6) && r.num()? == slot && transactions.is_empty())?;
                r.skip(8)?;
                r.links(&mut entries)?;
                for _ in 4..n {
                    r.skip(8)?;
                }
                block = true;
            }
            3..=5 => {
                for _ in 1..n {
                    r.skip(8)?;
                }
            }
            6 => {
                let frame = r.frame_tail(n)?;
                links += frame.next.len();
                frame_bytes += frame.data.len();
                check(frames.len() < 4096 && links <= 8192 && frame_bytes <= 8 * 1024 * 1024)?;
                frames.insert(cid, frame);
            }
            _ => return Err(bad()),
        }
        check(r.0.is_empty())?;
    }
    check(block)?;
    Ok(count)
}
