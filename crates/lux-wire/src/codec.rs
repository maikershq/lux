//! Little-endian bincode/wincode, ShortU16, and LEB128 wire reader and writer.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::{
    WireError, WireResult,
    types::{Hash, Pubkey, Signature},
};

/// Zero-copy little-endian binary reader matching Solana bincode/wincode formats.
pub struct WireReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> WireReader<'a> {
    pub const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub const fn position(&self) -> usize {
        self.pos
    }

    pub const fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub fn remaining_slice(&self) -> &'a [u8] {
        &self.buf[self.pos..]
    }

    pub fn slice(&self, start: usize, end: usize) -> &'a [u8] {
        &self.buf[start..end]
    }

    pub fn read_bytes(&mut self, len: usize) -> WireResult<&'a [u8]> {
        let end = self.pos.checked_add(len).ok_or(WireError::UnexpectedEof)?;
        if end > self.buf.len() {
            return Err(WireError::UnexpectedEof);
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub fn read_array<const N: usize>(&mut self) -> WireResult<[u8; N]> {
        let slice = self.read_bytes(N)?;
        Ok(slice.try_into().expect("checked slice length"))
    }

    pub fn read_u8(&mut self) -> WireResult<u8> {
        Ok(self.read_array::<1>()?[0])
    }

    pub fn read_u16(&mut self) -> WireResult<u16> {
        Ok(u16::from_le_bytes(self.read_array::<2>()?))
    }

    pub fn read_u32(&mut self) -> WireResult<u32> {
        Ok(u32::from_le_bytes(self.read_array::<4>()?))
    }

    pub fn read_u64(&mut self) -> WireResult<u64> {
        Ok(u64::from_le_bytes(self.read_array::<8>()?))
    }

    pub fn read_pubkey(&mut self) -> WireResult<Pubkey> {
        Ok(Pubkey(self.read_array::<32>()?))
    }

    pub fn read_hash(&mut self) -> WireResult<Hash> {
        Ok(Hash(self.read_array::<32>()?))
    }

    pub fn read_signature(&mut self) -> WireResult<Signature> {
        Ok(Signature(self.read_array::<64>()?))
    }

    /// Reads a Solana compact-u16 (`short_vec::ShortU16`, 1 to 3 bytes).
    pub fn read_short_u16(&mut self) -> WireResult<u16> {
        let mut val: u16 = 0;
        let mut shift = 0u32;
        for idx in 0..3 {
            let byte = self.read_u8()?;
            if idx == 2 && byte > 3 {
                return Err(WireError::InvalidVarint);
            }
            val |= u16::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(val);
            }
            shift += 7;
        }
        Err(WireError::InvalidVarint)
    }

    /// Reads an unsigned LEB128 varint `u16` (`solana_serde_varint` / `Leb128Int<u16>`).
    pub fn read_leb128_u16(&mut self) -> WireResult<u16> {
        let v = self.read_leb128_u64()?;
        u16::try_from(v).map_err(|_| WireError::InvalidVarint)
    }

    /// Reads an unsigned LEB128 varint `u64` (`solana_serde_varint` / `Leb128Int<u64>`).
    pub fn read_leb128_u64(&mut self) -> WireResult<u64> {
        let mut val = 0u64;
        let mut shift = 0u32;
        for idx in 0..10 {
            let byte = self.read_u8()?;
            if idx == 9 && byte > 1 {
                return Err(WireError::InvalidVarint);
            }
            val |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(val);
            }
            shift += 7;
        }
        Err(WireError::InvalidVarint)
    }

    pub fn read_vec_len(&mut self, max_items: usize) -> WireResult<usize> {
        let len = usize::try_from(self.read_u64()?).map_err(|_| WireError::UnexpectedEof)?;
        if len > max_items {
            return Err(WireError::PacketTooLarge(len));
        }
        Ok(len)
    }

    pub fn read_vec_bytes(&mut self, max_bytes: usize) -> WireResult<Vec<u8>> {
        let len = self.read_vec_len(max_bytes)?;
        Ok(self.read_bytes(len)?.to_vec())
    }

    pub fn read_ip_addr(&mut self) -> WireResult<IpAddr> {
        match self.read_u32()? {
            0 => Ok(IpAddr::V4(Ipv4Addr::from(self.read_array::<4>()?))),
            1 => Ok(IpAddr::V6(Ipv6Addr::from(self.read_array::<16>()?))),
            other => Err(WireError::InvalidDiscriminant(other)),
        }
    }

    /// Reads a `bv::BitVec<u64>` serialized via bincode/wincode: `(Option<Vec<u64>>, u64)`.
    pub fn read_bitvec_u64(&mut self) -> WireResult<(Vec<u64>, u64)> {
        let has_bits = self.read_u8()?;
        let blocks = match has_bits {
            0 => Vec::new(),
            1 => {
                let count = self.read_vec_len(4096)?;
                let mut out = Vec::with_capacity(count);
                for _ in 0..count {
                    out.push(self.read_u64()?);
                }
                out
            }
            other => return Err(WireError::InvalidDiscriminant(u32::from(other))),
        };
        let bit_len = self.read_u64()?;
        Ok((blocks, bit_len))
    }

    /// Reads a `bv::BitVec<u8>` serialized via bincode: `(Option<Vec<u8>>, u64)`.
    pub fn read_bitvec_u8(&mut self) -> WireResult<(Vec<u8>, u64)> {
        let has_bits = self.read_u8()?;
        let blocks = match has_bits {
            0 => Vec::new(),
            1 => self.read_vec_bytes(65_536)?,
            other => return Err(WireError::InvalidDiscriminant(u32::from(other))),
        };
        let bit_len = self.read_u64()?;
        Ok((blocks, bit_len))
    }
}

/// Little-endian binary writer matching Solana bincode/wincode formats.
#[derive(Default)]
pub struct WireWriter {
    buf: Vec<u8>,
}

impl WireWriter {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
        }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    pub fn write_u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    pub fn write_u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn write_bytes(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_pubkey(&mut self, pk: &Pubkey) {
        self.buf.extend_from_slice(pk.as_bytes());
    }

    pub fn write_hash(&mut self, hash: &Hash) {
        self.buf.extend_from_slice(hash.as_bytes());
    }

    pub fn write_signature(&mut self, sig: &Signature) {
        self.buf.extend_from_slice(sig.as_bytes());
    }

    pub fn write_short_u16(&mut self, mut v: u16) {
        loop {
            let mut elem = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                self.buf.push(elem);
                break;
            }
            elem |= 0x80;
            self.buf.push(elem);
        }
    }

    pub fn write_leb128_u16(&mut self, v: u16) {
        self.write_leb128_u64(u64::from(v));
    }

    pub fn write_leb128_u64(&mut self, mut v: u64) {
        loop {
            let mut elem = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                self.buf.push(elem);
                break;
            }
            elem |= 0x80;
            self.buf.push(elem);
        }
    }

    pub fn write_vec_bytes(&mut self, bytes: &[u8]) {
        self.write_u64(bytes.len() as u64);
        self.write_bytes(bytes);
    }

    pub fn write_ip_addr(&mut self, ip: IpAddr) {
        match ip {
            IpAddr::V4(v4) => {
                self.write_u32(0);
                self.write_bytes(&v4.octets());
            }
            IpAddr::V6(v6) => {
                self.write_u32(1);
                self.write_bytes(&v6.octets());
            }
        }
    }

    pub fn write_bitvec_u64(&mut self, blocks: &[u64], bit_len: u64) {
        if blocks.is_empty() {
            self.write_u8(0);
        } else {
            self.write_u8(1);
            self.write_u64(blocks.len() as u64);
            for &b in blocks {
                self.write_u64(b);
            }
        }
        self.write_u64(bit_len);
    }
}
