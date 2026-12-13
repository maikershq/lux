//! Agave 4.x / Alpenglow `BlockComponent` wire decoder (`EntryBatch` + `VersionedBlockMarker`).

use crate::{
    WireError, WireResult,
    codec::WireReader,
    tx::{Entry, read_versioned_tx},
    types::Hash,
};

/// Alpenglow `BlockHeaderV1` marker (parent slot and parent block id).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockHeaderV1 {
    pub parent_slot: u64,
    pub parent_block_id: Hash,
}

/// Alpenglow `UpdateParentV1` marker (updated parent slot and block id).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateParentV1 {
    pub new_parent_slot: u64,
    pub new_parent_block_id: Hash,
}

/// Aggregated BLS12-381 signature and `solana-signer-store` rank bitmap.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VotesAggregate {
    pub signature_compressed: [u8; 96],
    pub bitmap: Vec<u8>,
}

/// Alpenglow Votor block finalization certificate embedded inside `BlockFooterV1`.
///
/// - When `notar_aggregate` is `None`, `final_aggregate` is a Fast Finalization cert (`>= 80%` stake).
/// - When `notar_aggregate` is `Some`, both `notar_aggregate` (`>= 60%`) and `final_aggregate` (`>= 60%`)
///   form a Slow Finalization proof.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockFinalizationCert {
    pub slot: u64,
    pub block_id: Hash,
    pub final_aggregate: VotesAggregate,
    pub notar_aggregate: Option<VotesAggregate>,
}

/// Alpenglow `BlockFooterV1` marker metadata (bank hash, timestamp, user agent, finalization cert).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockFooterV1 {
    pub bank_hash: Hash,
    pub producer_time_nanos: u64,
    pub user_agent: String,
    pub block_final_cert: Option<BlockFinalizationCert>,
}

/// Parsed `VersionedBlockMarker` inside a `BlockComponent` whose `entry_count == 0`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlockMarker {
    BlockFooter(Box<BlockFooterV1>),
    BlockHeader(BlockHeaderV1),
    UpdateParent(UpdateParentV1),
    GenesisCertificate { slot: u64, block_id: Hash },
    Unknown { version: u16, variant: Option<u8> },
}

/// One reassembled `DATA_COMPLETE` shred segment per Agave `entry/src/block_component_parser.rs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlockComponent {
    EntryBatch(Vec<Entry>),
    Marker(BlockMarker),
}

/// Decodes one `DATA_COMPLETE` shred segment into either an `EntryBatch` or a `BlockMarker`.
///
/// Matches Agave `block_component_parser::parse`:
/// - `entry_count == 0` encodes a `VersionedBlockMarker` (u16 version + TLV payload).
/// - `entry_count > 0` encodes exactly `entry_count` bincode/wincode `Entry` structs; trailing
///   padding bytes after the last entry are intentionally ignored.
pub fn decode_block_component(payload: &[u8]) -> WireResult<BlockComponent> {
    if payload.is_empty() {
        return Ok(BlockComponent::EntryBatch(Vec::new()));
    }
    let mut r = WireReader::new(payload);
    let entry_count = r.read_u64()?;
    if entry_count == 0 {
        if r.remaining() < 2 {
            return Ok(BlockComponent::EntryBatch(Vec::new()));
        }
        return Ok(BlockComponent::Marker(decode_versioned_marker(&mut r)?));
    }

    let count = usize::try_from(entry_count).map_err(|_| WireError::PacketTooLarge(usize::MAX))?;
    if count > 100_000 {
        return Err(WireError::PacketTooLarge(count));
    }
    let mut entries = Vec::with_capacity(count.min(4096));
    for ei in 0..count {
        let num_hashes = r.read_u64()?;
        let hash = r.read_hash()?;
        let tx_count = r.read_vec_len(50_000)?;
        let mut transactions = Vec::with_capacity(tx_count.min(1024));
        for ti in 0..tx_count {
            let tx_pos = r.position();
            let tx = read_versioned_tx(&mut r).map_err(|e| {
                let rem = r.remaining_slice();
                let preview = &rem[..rem.len().min(24)];
                WireError::InvalidShred(format!(
                    "entry {ei}/{count} tx {ti}/{tx_count} at pos={tx_pos}/{} ({e}) next={preview:02x?}",
                    payload.len()
                ))
            })?;
            transactions.push(tx);
        }
        entries.push(Entry {
            num_hashes,
            hash,
            transactions,
        });
    }
    // Trailing padding bytes after the final entry in a DATA_COMPLETE batch are ignored.
    Ok(BlockComponent::EntryBatch(entries))
}

fn decode_versioned_marker(r: &mut WireReader<'_>) -> WireResult<BlockMarker> {
    let version = r.read_u16()?;
    if version != 1 {
        return Ok(BlockMarker::Unknown {
            version,
            variant: None,
        });
    }
    let variant = r.read_u8()?;
    let byte_len = usize::from(r.read_u16()?);
    let body = r.read_bytes(byte_len)?;
    let mut br = WireReader::new(body);

    match variant {
        // BlockMarkerV1::BlockFooter(LengthPrefixed<VersionedBlockFooter>)
        0 => {
            let inner_ver = br.read_u8()?;
            if inner_ver != 1 {
                return Ok(BlockMarker::Unknown {
                    version,
                    variant: Some(variant),
                });
            }
            let bank_hash = br.read_hash()?;
            let producer_time_nanos = br.read_u64()?;
            let ua_len = usize::from(br.read_u8()?);
            let ua_bytes = br.read_bytes(ua_len)?;
            let user_agent = String::from_utf8_lossy(ua_bytes).into_owned();
            let block_final_cert = if br.remaining() >= 1 && br.read_u8()? == 1 {
                Some(read_block_final_cert(&mut br)?)
            } else {
                None
            };
            Ok(BlockMarker::BlockFooter(Box::new(BlockFooterV1 {
                bank_hash,
                producer_time_nanos,
                user_agent,
                block_final_cert,
            })))
        }
        // BlockMarkerV1::BlockHeader(LengthPrefixed<VersionedBlockHeader>)
        1 => {
            let inner_ver = br.read_u8()?;
            if inner_ver != 1 {
                return Ok(BlockMarker::Unknown {
                    version,
                    variant: Some(variant),
                });
            }
            let parent_slot = br.read_u64()?;
            let parent_block_id = br.read_hash()?;
            Ok(BlockMarker::BlockHeader(BlockHeaderV1 {
                parent_slot,
                parent_block_id,
            }))
        }
        // BlockMarkerV1::UpdateParent(LengthPrefixed<VersionedUpdateParent>)
        2 => {
            let inner_ver = br.read_u8()?;
            if inner_ver != 1 {
                return Ok(BlockMarker::Unknown {
                    version,
                    variant: Some(variant),
                });
            }
            let new_parent_slot = br.read_u64()?;
            let new_parent_block_id = br.read_hash()?;
            Ok(BlockMarker::UpdateParent(UpdateParentV1 {
                new_parent_slot,
                new_parent_block_id,
            }))
        }
        // BlockMarkerV1::GenesisCertificate(LengthPrefixed<GenesisCertBlockMarker>)
        3 => {
            let slot = br.read_u64()?;
            let block_id = br.read_hash()?;
            Ok(BlockMarker::GenesisCertificate { slot, block_id })
        }
        _ => Ok(BlockMarker::Unknown {
            version,
            variant: Some(variant),
        }),
    }
}

fn read_votes_aggregate(r: &mut WireReader<'_>) -> WireResult<VotesAggregate> {
    let signature_compressed = r.read_array::<96>()?;
    let bitmap_len = usize::from(r.read_u16()?);
    let bitmap = r.read_bytes(bitmap_len)?.to_vec();
    Ok(VotesAggregate {
        signature_compressed,
        bitmap,
    })
}

fn read_block_final_cert(r: &mut WireReader<'_>) -> WireResult<BlockFinalizationCert> {
    let slot = r.read_u64()?;
    let block_id = r.read_hash()?;
    let final_aggregate = read_votes_aggregate(r)?;
    let notar_aggregate = if r.read_u8()? == 1 {
        Some(read_votes_aggregate(r)?)
    } else {
        None
    };
    Ok(BlockFinalizationCert {
        slot,
        block_id,
        final_aggregate,
        notar_aggregate,
    })
}
