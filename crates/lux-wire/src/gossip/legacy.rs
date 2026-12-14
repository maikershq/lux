//! Tolerant parsers for legacy/non-ContactInfo Agave v3.0 CRDS variants inside PullResponse batches.

use crate::{WireError, WireResult, codec::WireReader, tx::read_versioned_tx, types::Pubkey};

/// Metadata returned when skipping a legacy or auxiliary CRDS variant cleanly.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkippedCrds {
    pub tag: u32,
    pub from: Pubkey,
    pub wallclock: u64,
    pub latest_slot: Option<u64>,
}

fn skip_bincode_socket_addr(r: &mut WireReader<'_>) -> WireResult<()> {
    match r.read_u32()? {
        0 => {
            let _ = r.read_bytes(4)?;
            let _ = r.read_u16()?;
            Ok(())
        }
        1 => {
            let _ = r.read_bytes(16)?;
            let _ = r.read_u16()?;
            let _ = r.read_u32()?;
            let _ = r.read_u32()?;
            Ok(())
        }
        other => Err(WireError::InvalidDiscriminant(other)),
    }
}

pub(crate) fn skip_legacy_crds(tag: u32, r: &mut WireReader<'_>) -> WireResult<SkippedCrds> {
    match tag {
        // 0: LegacyContactInfo
        0 => {
            let from = r.read_pubkey()?;
            for _ in 0..10 {
                skip_bincode_socket_addr(r)?;
            }
            let wallclock = r.read_u64()?;
            let _shred_version = r.read_u16()?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: None,
            })
        }
        // 1: Vote(u8, Vote)
        1 => {
            let _idx = r.read_u8()?;
            let from = r.read_pubkey()?;
            let _tx = read_versioned_tx(r)?;
            let wallclock = r.read_u64()?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: None,
            })
        }
        // 2: LowestSlot(u8, LowestSlot)
        2 => {
            let _idx = r.read_u8()?;
            let from = r.read_pubkey()?;
            let _root = r.read_u64()?;
            let lowest = r.read_u64()?;
            let slots_len = r.read_vec_len(4096)?;
            for _ in 0..slots_len {
                let _ = r.read_u64()?;
            }
            let stash_len = r.read_vec_len(64)?;
            for _ in 0..stash_len {
                let _first_slot = r.read_u64()?;
                let _compression = r.read_u32()?;
                let _compressed = r.read_vec_bytes(4096)?;
            }
            let wallclock = r.read_u64()?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: Some(lowest),
            })
        }
        // 3: LegacySnapshotHashes, 4: AccountsHashes
        3 | 4 => {
            let from = r.read_pubkey()?;
            let len = r.read_vec_len(256)?;
            let mut max_slot = None;
            for _ in 0..len {
                let slot = r.read_u64()?;
                let _hash = r.read_hash()?;
                max_slot = Some(max_slot.map_or(slot, |m: u64| m.max(slot)));
            }
            let wallclock = r.read_u64()?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: max_slot,
            })
        }
        // 5: EpochSlots(u8, EpochSlots)
        5 => {
            let _idx = r.read_u8()?;
            let from = r.read_pubkey()?;
            let entries = r.read_vec_len(64)?;
            let mut max_slot = None;
            for _ in 0..entries {
                match r.read_u32()? {
                    0 => {
                        let first_slot = r.read_u64()?;
                        let num = r.read_u64()?;
                        let _compressed = r.read_vec_bytes(4096)?;
                        let end = first_slot.saturating_add(num);
                        max_slot = Some(max_slot.map_or(end, |m: u64| m.max(end)));
                    }
                    1 => {
                        let first_slot = r.read_u64()?;
                        let num = r.read_u64()?;
                        let _ = r.read_bitvec_u8()?;
                        let end = first_slot.saturating_add(num);
                        max_slot = Some(max_slot.map_or(end, |m: u64| m.max(end)));
                    }
                    other => return Err(WireError::InvalidDiscriminant(other)),
                }
            }
            let wallclock = r.read_u64()?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: max_slot,
            })
        }
        // 6: LegacyVersion, 7: Version
        6 | 7 => {
            let from = r.read_pubkey()?;
            let wallclock = r.read_u64()?;
            let _major = r.read_u16()?;
            let _minor = r.read_u16()?;
            let _patch = r.read_u16()?;
            if r.read_u8()? != 0 {
                let _commit = r.read_u32()?;
            }
            if tag == 7 {
                let _feature_set = r.read_u32()?;
            }
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: None,
            })
        }
        // 8: NodeInstance
        8 => {
            let from = r.read_pubkey()?;
            let wallclock = r.read_u64()?;
            let _timestamp = r.read_u64()?;
            let _token = r.read_u64()?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: None,
            })
        }
        // 9: DuplicateShred(u16, DuplicateShred)
        9 => {
            let _idx = r.read_u16()?;
            let from = r.read_pubkey()?;
            let wallclock = r.read_u64()?;
            let slot = r.read_u64()?;
            let _unused = r.read_u32()?;
            let _unused_type = r.read_u8()?;
            let _num_chunks = r.read_u8()?;
            let _chunk_index = r.read_u8()?;
            let _chunk = r.read_vec_bytes(2048)?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: Some(slot),
            })
        }
        // 12: RestartLastVotedForkSlots
        12 => {
            let from = r.read_pubkey()?;
            let wallclock = r.read_u64()?;
            match r.read_u32()? {
                0 => {
                    let n = r.read_vec_len(4096)?;
                    for _ in 0..n {
                        let _ = r.read_u16()?;
                    }
                }
                1 => {
                    let _ = r.read_bitvec_u8()?;
                }
                other => return Err(WireError::InvalidDiscriminant(other)),
            }
            let last_voted_slot = r.read_u64()?;
            let _last_voted_hash = r.read_hash()?;
            let _shred_version = r.read_u16()?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: Some(last_voted_slot),
            })
        }
        // 13: RestartHeaviestFork
        13 => {
            let from = r.read_pubkey()?;
            let wallclock = r.read_u64()?;
            let last_slot = r.read_u64()?;
            let _last_slot_hash = r.read_hash()?;
            let _observed_stake = r.read_u64()?;
            let _shred_version = r.read_u16()?;
            Ok(SkippedCrds {
                tag,
                from,
                wallclock,
                latest_slot: Some(last_slot),
            })
        }
        other => Err(WireError::InvalidDiscriminant(other)),
    }
}
