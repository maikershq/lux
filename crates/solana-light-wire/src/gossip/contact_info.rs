//! Agave `ContactInfo` v2, `SocketKind`, and `Version` wire codecs.

use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
};

use serde::{Deserialize, Serialize};

use crate::{
    WireError, WireResult,
    codec::{WireReader, WireWriter},
    types::Pubkey,
};

/// Agave `ContactInfo` socket tag constants.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum SocketKind {
    Gossip = 0,
    ServeRepairQuic = 1,
    Rpc = 2,
    RpcPubsub = 3,
    ServeRepair = 4,
    Tpu = 5,
    TpuForwards = 6,
    TpuForwardsQuic = 7,
    TpuQuic = 8,
    TpuVote = 9,
    Tvu = 10,
    TvuQuic = 11,
    TpuVoteQuic = 12,
    Alpenglow = 13,
}

impl SocketKind {
    pub fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::Gossip),
            1 => Some(Self::ServeRepairQuic),
            2 => Some(Self::Rpc),
            3 => Some(Self::RpcPubsub),
            4 => Some(Self::ServeRepair),
            5 => Some(Self::Tpu),
            6 => Some(Self::TpuForwards),
            7 => Some(Self::TpuForwardsQuic),
            8 => Some(Self::TpuQuic),
            9 => Some(Self::TpuVote),
            10 => Some(Self::Tvu),
            11 => Some(Self::TvuQuic),
            12 => Some(Self::TpuVoteQuic),
            13 => Some(Self::Alpenglow),
            _ => None,
        }
    }
}

/// Agave `solana_version::Version` wire fields.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version {
    pub major: u16,
    pub minor: u16,
    pub patch: u16,
    pub commit: u32,
    pub feature_set: u32,
    pub client: u16,
}

impl Version {
    pub const fn new(major: u16, minor: u16, patch: u16) -> Self {
        Self {
            major,
            minor,
            patch,
            commit: 0,
            feature_set: 0,
            client: 3,
        }
    }

    pub fn write_to(&self, w: &mut WireWriter) {
        w.write_leb128_u16(self.major);
        w.write_leb128_u16(self.minor);
        w.write_leb128_u16(self.patch);
        w.write_u32(self.commit);
        w.write_u32(self.feature_set);
        w.write_leb128_u16(self.client);
    }

    pub fn read_from(r: &mut WireReader<'_>) -> WireResult<Self> {
        let major = r.read_leb128_u16()?;
        let minor = r.read_leb128_u16()? & 0x3fff;
        let patch = r.read_leb128_u16()?;
        let commit = r.read_u32()?;
        let feature_set = r.read_u32()?;
        let client = r.read_leb128_u16()?;
        Ok(Self {
            major,
            minor,
            patch,
            commit,
            feature_set,
            client,
        })
    }
}

/// Compact Agave `ContactInfo` (CRDS variant 11).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContactInfo {
    pub pubkey: Pubkey,
    pub wallclock: u64,
    pub outset: u64,
    pub shred_version: u16,
    pub version: Version,
    pub sockets: BTreeMap<SocketKind, SocketAddr>,
}

impl ContactInfo {
    pub fn new(pubkey: Pubkey, wallclock: u64, shred_version: u16, version: Version) -> Self {
        Self {
            pubkey,
            wallclock,
            outset: wallclock.saturating_mul(1_000),
            shred_version,
            version,
            sockets: BTreeMap::new(),
        }
    }

    pub fn set_socket(&mut self, kind: SocketKind, addr: SocketAddr) {
        self.sockets.insert(kind, addr);
    }

    pub fn socket(&self, kind: SocketKind) -> Option<SocketAddr> {
        self.sockets.get(&kind).copied()
    }

    pub fn write_to(&self, w: &mut WireWriter) {
        w.write_pubkey(&self.pubkey);
        w.write_leb128_u64(self.wallclock);
        w.write_u64(self.outset);
        w.write_u16(self.shred_version);
        self.version.write_to(w);

        let mut addrs: Vec<IpAddr> = Vec::new();
        let mut entries: Vec<(u8, u8, u16)> = Vec::with_capacity(self.sockets.len());
        for (&kind, &sock) in &self.sockets {
            let ip_idx = match addrs.iter().position(|a| *a == sock.ip()) {
                Some(i) => i as u8,
                None => {
                    addrs.push(sock.ip());
                    (addrs.len() - 1) as u8
                }
            };
            entries.push((kind as u8, ip_idx, sock.port()));
        }
        entries.sort_by_key(|&(_, _, port)| port);

        w.write_short_u16(addrs.len() as u16);
        for ip in addrs {
            w.write_ip_addr(ip);
        }

        w.write_short_u16(entries.len() as u16);
        let mut prev_port = 0u16;
        for (key, index, port) in entries {
            let offset = port.saturating_sub(prev_port);
            prev_port = port;
            w.write_u8(key);
            w.write_u8(index);
            w.write_leb128_u16(offset);
        }
        w.write_short_u16(0);
    }

    pub fn read_from(r: &mut WireReader<'_>) -> WireResult<Self> {
        let pubkey = r.read_pubkey()?;
        let wallclock = r.read_leb128_u64()?;
        let outset = r.read_u64()?;
        let shred_version = r.read_u16()?;
        let version = Version::read_from(r)?;

        let addr_count = usize::from(r.read_short_u16()?);
        let mut addrs = Vec::with_capacity(addr_count);
        for _ in 0..addr_count {
            addrs.push(r.read_ip_addr()?);
        }

        let sock_count = usize::from(r.read_short_u16()?);
        let mut sockets = BTreeMap::new();
        let mut port = 0u16;
        for _ in 0..sock_count {
            let key = r.read_u8()?;
            let index = usize::from(r.read_u8()?);
            let offset = r.read_leb128_u16()?;
            port = port.checked_add(offset).ok_or(WireError::InvalidVarint)?;
            if let (Some(kind), Some(&ip)) = (SocketKind::from_tag(key), addrs.get(index))
                && port != 0
            {
                sockets.insert(kind, SocketAddr::new(ip, port));
            }
        }

        let ext_count = usize::from(r.read_short_u16()?);
        for _ in 0..ext_count {
            let _ext_type = r.read_u8()?;
            let ext_len =
                usize::try_from(r.read_leb128_u64()?).map_err(|_| WireError::UnexpectedEof)?;
            let _ = r.read_bytes(ext_len)?;
        }

        Ok(Self {
            pubkey,
            wallclock,
            outset,
            shred_version,
            version,
            sockets,
        })
    }
}
