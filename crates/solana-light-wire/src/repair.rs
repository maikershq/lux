//! Agave ServeRepair UDP protocol requests, signing, Ping/Pong, and shred+nonce response parsing.

use crate::{
    WireError, WireResult,
    codec::{WireReader, WireWriter},
    gossip::{Ping, Pong},
    shred::ShredVariant,
    types::{Keypair, Pubkey, Signature},
};

/// Size of `RepairResponse::Ping(Ping<32>)`: 4-byte discriminant + 32B pubkey + 32B token + 64B sig.
pub const REPAIR_PING_RESPONSE_BYTES: usize = 4 + 32 + 32 + 64;

/// Header shared by signed `RepairProtocol` requests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairRequestHeader {
    pub signature: Signature,
    pub sender: Pubkey,
    pub recipient: Pubkey,
    pub timestamp: u64,
    pub nonce: u32,
}

impl RepairRequestHeader {
    pub const fn new(sender: Pubkey, recipient: Pubkey, timestamp: u64, nonce: u32) -> Self {
        Self {
            signature: Signature([0u8; 64]),
            sender,
            recipient,
            timestamp,
            nonce,
        }
    }

    fn write_to(&self, w: &mut WireWriter) {
        w.write_signature(&self.signature);
        w.write_pubkey(&self.sender);
        w.write_pubkey(&self.recipient);
        w.write_u64(self.timestamp);
        w.write_u32(self.nonce);
    }
}

/// Active `RepairProtocol` variants matching Agave `core/src/repair/serve_repair.rs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepairProtocol {
    Pong(Pong),
    WindowIndex {
        header: RepairRequestHeader,
        slot: u64,
        shred_index: u64,
    },
    HighestWindowIndex {
        header: RepairRequestHeader,
        slot: u64,
        shred_index: u64,
    },
    Orphan {
        header: RepairRequestHeader,
        slot: u64,
    },
}

impl RepairProtocol {
    pub fn to_unsigned_bytes(&self) -> Vec<u8> {
        let mut w = WireWriter::with_capacity(160);
        match self {
            Self::Pong(pong) => {
                w.write_u32(7);
                pong.write_to(&mut w);
            }
            Self::WindowIndex {
                header,
                slot,
                shred_index,
            } => {
                w.write_u32(8);
                header.write_to(&mut w);
                w.write_u64(*slot);
                w.write_u64(*shred_index);
            }
            Self::HighestWindowIndex {
                header,
                slot,
                shred_index,
            } => {
                w.write_u32(9);
                header.write_to(&mut w);
                w.write_u64(*slot);
                w.write_u64(*shred_index);
            }
            Self::Orphan { header, slot } => {
                w.write_u32(10);
                header.write_to(&mut w);
                w.write_u64(*slot);
            }
        }
        w.into_bytes()
    }
}

/// Serializes and signs a `RepairProtocol` request per Agave `repair_proto_to_bytes`.
///
/// The Ed25519 signature covers `[payload[..4], payload[68..]]` and is written into `payload[4..68]`.
pub fn sign_repair_request(request: &RepairProtocol, keypair: &Keypair) -> Vec<u8> {
    let mut payload = request.to_unsigned_bytes();
    if matches!(request, RepairProtocol::Pong(_)) {
        return payload;
    }
    let mut signable = Vec::with_capacity(payload.len().saturating_sub(64));
    signable.extend_from_slice(&payload[..4]);
    signable.extend_from_slice(&payload[68..]);
    let sig = keypair.sign(&signable);
    payload[4..68].copy_from_slice(sig.as_bytes());
    payload
}

/// Attempts to parse a `RepairResponse::Ping(Ping<32>)` challenge sent by `ServeRepair`.
pub fn parse_repair_ping(packet: &[u8]) -> Option<Ping> {
    if packet.len() != REPAIR_PING_RESPONSE_BYTES {
        return None;
    }
    let mut r = WireReader::new(packet);
    if r.read_u32().ok()? != 0 {
        return None;
    }
    let ping = Ping::read_from(&mut r).ok()?;
    ping.verify().then_some(ping)
}

/// Extracts `(shred_bytes, nonce)` from a `ServeRepair` UDP shred response packet.
pub fn parse_repair_response(packet: &[u8]) -> WireResult<(&[u8], u32)> {
    if packet.len() < 65 + 4 {
        return Err(WireError::UnexpectedEof);
    }
    let variant = ShredVariant::from_byte(packet[64])?;
    let shred_len = variant.payload_size();
    let nonce_offset = packet
        .len()
        .checked_sub(4)
        .ok_or(WireError::UnexpectedEof)?;
    if nonce_offset < shred_len {
        return Err(WireError::InvalidShred(format!(
            "repair packet too short: {} < {}",
            packet.len(),
            shred_len + 4
        )));
    }
    let nonce = u32::from_le_bytes(
        packet[nonce_offset..nonce_offset + 4]
            .try_into()
            .expect("4-byte nonce"),
    );
    Ok((&packet[..shred_len], nonce))
}
