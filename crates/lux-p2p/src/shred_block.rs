//! Shared Merkle-shred slot assembler (chained root checks, FEC recovery, Alpenglow `BlockComponent`).

use std::collections::{BTreeMap, HashMap, HashSet};

use lux_wire::{
    block_component::{BlockComponent, BlockFinalizationCert, BlockMarker, decode_block_component},
    shred::{DataShred, FecSetAssembler, ParsedShred},
    tx::{Entry, RawTransaction},
    types::Hash,
};
use tracing::debug;

use crate::P2pResult;

/// Reassembled Solana block decoded directly from Merkle shreds (zero RPC read).
#[derive(Clone, Debug)]
pub struct ReassembledBlock {
    pub slot: u64,
    pub shred_count: usize,
    pub entries: Vec<Entry>,
    /// PoH blockhash (hash of the final Entry in the slot).
    pub blockhash: Option<Hash>,
    /// Alpenglow parent slot from `BlockHeaderV1` / `UpdateParentV1`, if present.
    pub parent_slot: Option<u64>,
    /// Alpenglow parent block ID from `BlockHeaderV1` / `UpdateParentV1`, if present.
    pub parent_block_id: Option<Hash>,
    /// Alpenglow `BlockFooterV1` bank hash, if present.
    pub bank_hash: Option<Hash>,
    /// Alpenglow `BlockFooterV1` validator user agent, if present.
    pub user_agent: Option<String>,
    /// Alpenglow `BlockFooterV1` Votor BLS12-381 finalization certificate, if present.
    pub final_cert: Option<BlockFinalizationCert>,
}

impl ReassembledBlock {
    pub fn transactions(&self) -> impl Iterator<Item = &RawTransaction> {
        self.entries.iter().flat_map(|e| e.transactions.iter())
    }
}

/// Incremental per-slot Merkle shred assembler shared by `RepairClient` and `MulticastShredListener`.
///
/// Enforces `chained_merkle_root` consistency across shreds in the same FEC set and automatically
/// triggers Reed-Solomon FEC recovery as soon as enough data + coding shreds arrive.
pub struct SlotAssembler {
    slot: u64,
    data_by_idx: BTreeMap<u32, DataShred>,
    fec_sets: HashMap<u32, FecSetAssembler>,
    fec_chained_roots: HashMap<u32, Hash>,
    completed_fecs: HashSet<u32>,
    last_shred_idx: Option<u32>,
}

impl SlotAssembler {
    pub fn new(slot: u64) -> Self {
        Self {
            slot,
            data_by_idx: BTreeMap::new(),
            fec_sets: HashMap::new(),
            fec_chained_roots: HashMap::new(),
            completed_fecs: HashSet::new(),
            last_shred_idx: None,
        }
    }

    pub fn slot(&self) -> u64 {
        self.slot
    }

    pub fn last_shred_idx(&self) -> Option<u32> {
        self.last_shred_idx
    }

    pub fn data_shred_count(&self) -> usize {
        self.data_by_idx.len()
    }

    pub fn has_data_shred(&self, idx: u32) -> bool {
        self.data_by_idx.contains_key(&idx)
    }

    pub fn is_complete(&self) -> bool {
        self.last_shred_idx
            .is_some_and(|last| (0..=last).all(|i| self.data_by_idx.contains_key(&i)))
    }

    /// Ingests one parsed shred, rejecting inconsistent `chained_merkle_root` values within an FEC set.
    pub fn ingest(&mut self, parsed: ParsedShred) -> bool {
        match parsed {
            ParsedShred::Data(d) if d.slot == self.slot => {
                if !self.check_chained_root(d.fec_set_index, d.chained_merkle_root) {
                    return false;
                }
                if d.last_in_slot() {
                    self.last_shred_idx = Some(d.index);
                }
                let fec_idx = d.fec_set_index;
                self.data_by_idx.insert(d.index, d.clone());
                if self.completed_fecs.contains(&fec_idx) {
                    return true;
                }
                let fec = self.fec_sets.entry(fec_idx).or_default();
                let _ = fec.insert(ParsedShred::Data(d));
                self.try_finish_fec(fec_idx);
                true
            }
            ParsedShred::Code(c) if c.slot == self.slot => {
                if !self.check_chained_root(c.fec_set_index, c.chained_merkle_root) {
                    return false;
                }
                let fec_idx = c.fec_set_index;
                if self.completed_fecs.contains(&fec_idx) {
                    return true;
                }
                let fec = self.fec_sets.entry(fec_idx).or_default();
                let _ = fec.insert(ParsedShred::Code(c));
                self.try_finish_fec(fec_idx);
                true
            }
            _ => false,
        }
    }

    /// Runs a final FEC recovery pass across all incomplete FEC sets.
    pub fn finalize_pending_fecs(&mut self) {
        let pending: Vec<u32> = self
            .fec_sets
            .keys()
            .copied()
            .filter(|k| !self.completed_fecs.contains(k))
            .collect();
        for fec_idx in pending {
            self.try_finish_fec(fec_idx);
        }
    }

    pub fn assemble(&self) -> P2pResult<ReassembledBlock> {
        assemble_block(self.slot, &self.data_by_idx)
    }

    fn check_chained_root(&mut self, fec_idx: u32, root: Option<Hash>) -> bool {
        let Some(r) = root else {
            return true;
        };
        match self.fec_chained_roots.get(&fec_idx) {
            Some(&expected) => expected == r,
            None => {
                self.fec_chained_roots.insert(fec_idx, r);
                true
            }
        }
    }

    fn try_finish_fec(&mut self, fec_idx: u32) {
        if let Some(fec) = self.fec_sets.get(&fec_idx)
            && let Ok(Some(recovered)) = fec.try_recover()
        {
            self.completed_fecs.insert(fec_idx);
            for rd in recovered {
                if rd.last_in_slot() {
                    self.last_shred_idx = Some(rd.index);
                }
                self.data_by_idx.insert(rd.index, rd);
            }
        }
    }
}

pub(crate) fn assemble_block(
    slot: u64,
    data_by_idx: &BTreeMap<u32, DataShred>,
) -> P2pResult<ReassembledBlock> {
    let mut entries = Vec::new();
    let mut segment = Vec::new();
    let mut parent_slot = None;
    let mut parent_block_id = None;
    let mut bank_hash = None;
    let mut user_agent = None;
    let mut final_cert = None;

    for shred in data_by_idx.values() {
        segment.extend_from_slice(&shred.payload);
        if shred.data_complete() && !segment.is_empty() {
            let component = decode_block_component(&segment).inspect_err(|err| {
                debug!(
                    slot,
                    shred_idx = shred.index,
                    flags = format_args!("0x{:02x}", shred.flags),
                    seg_len = segment.len(),
                    prefix = format_args!("{:02x?}", &segment[..segment.len().min(32)]),
                    %err,
                    "block component decode failed"
                );
            })?;
            apply_component(
                component,
                &mut entries,
                &mut parent_slot,
                &mut parent_block_id,
                &mut bank_hash,
                &mut user_agent,
                &mut final_cert,
            );
            segment.clear();
        }
    }
    if !segment.is_empty() {
        apply_component(
            decode_block_component(&segment)?,
            &mut entries,
            &mut parent_slot,
            &mut parent_block_id,
            &mut bank_hash,
            &mut user_agent,
            &mut final_cert,
        );
    }

    let blockhash = entries.last().map(|e| e.hash);
    Ok(ReassembledBlock {
        slot,
        shred_count: data_by_idx.len(),
        entries,
        blockhash,
        parent_slot,
        parent_block_id,
        bank_hash,
        user_agent,
        final_cert,
    })
}

fn apply_component(
    component: BlockComponent,
    entries: &mut Vec<Entry>,
    parent_slot: &mut Option<u64>,
    parent_block_id: &mut Option<Hash>,
    bank_hash: &mut Option<Hash>,
    user_agent: &mut Option<String>,
    final_cert: &mut Option<BlockFinalizationCert>,
) {
    match component {
        BlockComponent::EntryBatch(mut batch) => entries.append(&mut batch),
        BlockComponent::Marker(BlockMarker::BlockHeader(h)) => {
            *parent_slot = Some(h.parent_slot);
            *parent_block_id = Some(h.parent_block_id);
        }
        BlockComponent::Marker(BlockMarker::UpdateParent(u)) => {
            *parent_slot = Some(u.new_parent_slot);
            *parent_block_id = Some(u.new_parent_block_id);
        }
        BlockComponent::Marker(BlockMarker::BlockFooter(f)) => {
            *bank_hash = Some(f.bank_hash);
            *user_agent = Some(f.user_agent);
            if f.block_final_cert.is_some() {
                *final_cert = f.block_final_cert;
            }
        }
        BlockComponent::Marker(_) => {}
    }
}
