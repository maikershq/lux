//! Agave v3.0 / v4.0 Gossip CRDS wire protocol (Ping/Pong, PullRequest/Response, ContactInfo v2).

mod contact_info;
mod legacy;

pub use contact_info::{ContactInfo, SocketKind, Version};
pub use legacy::SkippedCrds;

use rand::RngCore;
use serde::{Deserialize, Serialize};

use crate::{
    WireError, WireResult,
    codec::{WireReader, WireWriter},
    types::{Hash, Keypair, Pubkey, Signature, sha256v, verify_ed25519_batch},
};

const PING_PONG_HASH_PREFIX: &[u8] = b"SOLANA_PING_PONG";

/// Snapshot slot/hash advertisement (CRDS variant 10).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotHashes {
    pub from: Pubkey,
    pub full: (u64, Hash),
    pub incremental: Vec<(u64, Hash)>,
    pub wallclock: u64,
}

/// CRDS replicated value payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CrdsData {
    SnapshotHashes(SnapshotHashes),
    ContactInfo(ContactInfo),
    Other(SkippedCrds),
}

impl CrdsData {
    pub fn pubkey(&self) -> Pubkey {
        match self {
            Self::SnapshotHashes(s) => s.from,
            Self::ContactInfo(c) => c.pubkey,
            Self::Other(s) => s.from,
        }
    }

    pub fn write_to(&self, w: &mut WireWriter) {
        match self {
            Self::SnapshotHashes(s) => {
                w.write_u32(10);
                w.write_pubkey(&s.from);
                w.write_u64(s.full.0);
                w.write_hash(&s.full.1);
                w.write_u64(s.incremental.len() as u64);
                for (slot, hash) in &s.incremental {
                    w.write_u64(*slot);
                    w.write_hash(hash);
                }
                w.write_u64(s.wallclock);
            }
            Self::ContactInfo(c) => {
                w.write_u32(11);
                c.write_to(w);
            }
            Self::Other(_) => {}
        }
    }

    pub fn read_from(r: &mut WireReader<'_>) -> WireResult<Self> {
        let tag = r.read_u32()?;
        match tag {
            10 => {
                let from = r.read_pubkey()?;
                let full_slot = r.read_u64()?;
                let full_hash = r.read_hash()?;
                let inc_len = r.read_vec_len(64)?;
                let mut incremental = Vec::with_capacity(inc_len);
                for _ in 0..inc_len {
                    incremental.push((r.read_u64()?, r.read_hash()?));
                }
                let wallclock = r.read_u64()?;
                Ok(Self::SnapshotHashes(SnapshotHashes {
                    from,
                    full: (full_slot, full_hash),
                    incremental,
                    wallclock,
                }))
            }
            11 => Ok(Self::ContactInfo(ContactInfo::read_from(r)?)),
            other => Ok(Self::Other(legacy::skip_legacy_crds(other, r)?)),
        }
    }
}

/// Signed CRDS envelope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CrdsValue {
    pub signature: Signature,
    pub data: CrdsData,
    raw_data: Vec<u8>,
}

impl CrdsValue {
    pub fn new_signed(data: CrdsData, keypair: &Keypair) -> Self {
        let mut w = WireWriter::new();
        data.write_to(&mut w);
        let raw_data = w.into_bytes();
        let signature = keypair.sign(&raw_data);
        Self {
            signature,
            data,
            raw_data,
        }
    }

    pub fn verify(&self) -> bool {
        self.signature.verify(&self.data.pubkey(), &self.raw_data)
    }

    /// Batch-verifies multiple CRDS signatures using Ed25519 multi-scalar verification,
    /// falling back to per-entry verification only when a batch contains an invalid item.
    pub fn verify_batch(values: &[Self]) -> Vec<bool> {
        match values.len() {
            0 => return Vec::new(),
            1 => return vec![values[0].verify()],
            _ => {}
        }
        let pubkeys: Vec<Pubkey> = values.iter().map(|v| v.data.pubkey()).collect();
        let items: Vec<(&Pubkey, &[u8], &Signature)> = values
            .iter()
            .zip(&pubkeys)
            .map(|(v, pk)| (pk, v.raw_data.as_slice(), &v.signature))
            .collect();
        if verify_ed25519_batch(&items) {
            vec![true; values.len()]
        } else {
            values.iter().map(Self::verify).collect()
        }
    }

    pub fn write_to(&self, w: &mut WireWriter) {
        w.write_signature(&self.signature);
        if !self.raw_data.is_empty() {
            w.write_bytes(&self.raw_data);
        } else {
            self.data.write_to(w);
        }
    }

    pub fn read_from(r: &mut WireReader<'_>) -> WireResult<Self> {
        let signature = r.read_signature()?;
        let data_start = r.position();
        let full_slice = r.remaining_slice();
        let data = CrdsData::read_from(r)?;
        let data_len = r.position() - data_start;
        let raw_data = full_slice[..data_len].to_vec();
        Ok(Self {
            signature,
            data,
            raw_data,
        })
    }
}

/// Gossip & Repair Ping message (`Ping<32>`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ping {
    pub from: Pubkey,
    pub token: [u8; 32],
    pub signature: Signature,
}

impl Ping {
    pub fn new_random(keypair: &Keypair) -> Self {
        let mut token = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut token);
        let signature = keypair.sign(&token);
        Self {
            from: keypair.pubkey(),
            token,
            signature,
        }
    }

    pub fn verify(&self) -> bool {
        self.signature.verify(&self.from, &self.token)
    }

    pub fn write_to(&self, w: &mut WireWriter) {
        w.write_pubkey(&self.from);
        w.write_bytes(&self.token);
        w.write_signature(&self.signature);
    }

    pub fn read_from(r: &mut WireReader<'_>) -> WireResult<Self> {
        Ok(Self {
            from: r.read_pubkey()?,
            token: r.read_array::<32>()?,
            signature: r.read_signature()?,
        })
    }
}

/// Gossip & Repair Pong message answering a received `Ping`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pong {
    pub from: Pubkey,
    pub hash: Hash,
    pub signature: Signature,
}

impl Pong {
    pub fn from_ping(ping: &Ping, keypair: &Keypair) -> Self {
        let hash = sha256v(&[PING_PONG_HASH_PREFIX, &ping.token]);
        let signature = keypair.sign(hash.as_bytes());
        Self {
            from: keypair.pubkey(),
            hash,
            signature,
        }
    }

    pub fn verify(&self) -> bool {
        self.signature.verify(&self.from, self.hash.as_bytes())
    }

    pub fn write_to(&self, w: &mut WireWriter) {
        w.write_pubkey(&self.from);
        w.write_hash(&self.hash);
        w.write_signature(&self.signature);
    }

    pub fn read_from(r: &mut WireReader<'_>) -> WireResult<Self> {
        Ok(Self {
            from: r.read_pubkey()?,
            hash: r.read_hash()?,
            signature: r.read_signature()?,
        })
    }
}

/// Partitioned Bloom filter sent inside `Protocol::PullRequest`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CrdsFilter {
    pub keys: Vec<u64>,
    pub bits: Vec<u64>,
    pub bit_len: u64,
    pub num_bits_set: u64,
    pub mask: u64,
    pub mask_bits: u32,
}

impl CrdsFilter {
    /// Creates an empty filter covering bucket `seed` out of `2^mask_bits`.
    /// Use `mask_bits >= 6` to pass Agave `MIN_PULL_REQUEST_MASK_BITS` sanitization.
    pub fn empty_with_mask(mask_bits: u32, seed: u64) -> Self {
        let shifted = if mask_bits == 0 {
            0
        } else {
            seed.wrapping_shl(64 - mask_bits)
        };
        let lsb = (!0u64).checked_shr(mask_bits).unwrap_or(0);
        Self {
            keys: vec![1],
            bits: vec![0u64; 1],
            bit_len: 64,
            num_bits_set: 0,
            mask: shifted | lsb,
            mask_bits,
        }
    }

    pub fn write_to(&self, w: &mut WireWriter) {
        w.write_u64(self.keys.len() as u64);
        for &k in &self.keys {
            w.write_u64(k);
        }
        w.write_bitvec_u64(&self.bits, self.bit_len);
        w.write_u64(self.num_bits_set);
        w.write_u64(self.mask);
        w.write_u32(self.mask_bits);
    }

    pub fn read_from(r: &mut WireReader<'_>) -> WireResult<Self> {
        let key_len = r.read_vec_len(128)?;
        let mut keys = Vec::with_capacity(key_len);
        for _ in 0..key_len {
            keys.push(r.read_u64()?);
        }
        let (bits, bit_len) = r.read_bitvec_u64()?;
        let num_bits_set = r.read_u64()?;
        let mask = r.read_u64()?;
        let mask_bits = r.read_u32()?;
        Ok(Self {
            keys,
            bits,
            bit_len,
            num_bits_set,
            mask,
            mask_bits,
        })
    }
}

/// Top-level Agave gossip UDP packet enum.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Protocol {
    PullRequest(CrdsFilter, CrdsValue),
    PullResponse(Pubkey, Vec<CrdsValue>),
    PushMessage(Pubkey, Vec<CrdsValue>),
    PruneMessage(Pubkey),
    PingMessage(Ping),
    PongMessage(Pong),
}

impl Protocol {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut w = WireWriter::with_capacity(512);
        match self {
            Self::PullRequest(filter, caller) => {
                w.write_u32(0);
                filter.write_to(&mut w);
                caller.write_to(&mut w);
            }
            Self::PullResponse(from, values) => {
                w.write_u32(1);
                w.write_pubkey(from);
                w.write_u64(values.len() as u64);
                for v in values {
                    v.write_to(&mut w);
                }
            }
            Self::PushMessage(from, values) => {
                w.write_u32(2);
                w.write_pubkey(from);
                w.write_u64(values.len() as u64);
                for v in values {
                    v.write_to(&mut w);
                }
            }
            Self::PruneMessage(from) => {
                w.write_u32(3);
                w.write_pubkey(from);
            }
            Self::PingMessage(ping) => {
                w.write_u32(4);
                ping.write_to(&mut w);
            }
            Self::PongMessage(pong) => {
                w.write_u32(5);
                pong.write_to(&mut w);
            }
        }
        w.into_bytes()
    }

    pub fn from_bytes(bytes: &[u8]) -> WireResult<Self> {
        let mut r = WireReader::new(bytes);
        match r.read_u32()? {
            0 => Ok(Self::PullRequest(
                CrdsFilter::read_from(&mut r)?,
                CrdsValue::read_from(&mut r)?,
            )),
            1 => {
                let from = r.read_pubkey()?;
                let count = r.read_vec_len(64)?;
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(CrdsValue::read_from(&mut r)?);
                }
                Ok(Self::PullResponse(from, vals))
            }
            2 => {
                let from = r.read_pubkey()?;
                let count = r.read_vec_len(64)?;
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(CrdsValue::read_from(&mut r)?);
                }
                Ok(Self::PushMessage(from, vals))
            }
            3 => Ok(Self::PruneMessage(r.read_pubkey()?)),
            4 => Ok(Self::PingMessage(Ping::read_from(&mut r)?)),
            5 => Ok(Self::PongMessage(Pong::read_from(&mut r)?)),
            other => Err(WireError::InvalidDiscriminant(other)),
        }
    }
}
