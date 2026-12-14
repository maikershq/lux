//! Reed-Solomon FEC recovery for Merkle shreds plus deterministic FEC test builder.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, OnceLock},
};

use reed_solomon_erasure::galois_8::ReedSolomon;

type RsCodecMap = HashMap<(usize, usize), Arc<ReedSolomon>>;

fn cached_reed_solomon(num_data: usize, num_code: usize) -> WireResult<Arc<ReedSolomon>> {
    static CACHE: OnceLock<Mutex<RsCodecMap>> = OnceLock::new();
    let map = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().expect("rs codec cache lock");
    if let Some(codec) = guard.get(&(num_data, num_code)) {
        return Ok(codec.clone());
    }
    let codec = Arc::new(
        ReedSolomon::new(num_data, num_code).map_err(|e| WireError::FecError(e.to_string()))?,
    );
    guard.insert((num_data, num_code), codec.clone());
    Ok(codec)
}

use super::{
    CodeShred, DataShred, FLAG_LAST_SHRED_IN_SLOT, ParsedShred, SIZE_OF_CODE_HEADERS,
    SIZE_OF_CODE_PAYLOAD, SIZE_OF_DATA_HEADERS, SIZE_OF_DATA_PAYLOAD, SIZE_OF_SIGNATURE,
    ShredVariant,
};
use crate::{WireError, WireResult, types::Hash};

/// Collects data and coding shreds for one FEC set and recovers missing data shreds via Reed-Solomon.
#[derive(Default)]
pub struct FecSetAssembler {
    fec_set_index: Option<u32>,
    num_data: Option<usize>,
    num_code: Option<usize>,
    shard_len: Option<usize>,
    data_shreds: BTreeMap<usize, DataShred>,
    code_shreds: BTreeMap<usize, CodeShred>,
}

impl FecSetAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, shred: ParsedShred) -> WireResult<()> {
        match shred {
            ParsedShred::Data(d) => {
                let base = *self.fec_set_index.get_or_insert(d.fec_set_index);
                if d.fec_set_index != base {
                    return Err(WireError::InvalidShred("mismatched fec_set_index".into()));
                }
                let pos = d.index.checked_sub(base).ok_or_else(|| {
                    WireError::InvalidShred("data shred index < fec_set_index".into())
                })? as usize;
                self.shard_len.get_or_insert(d.raw_erasure_shard.len());
                self.data_shreds.insert(pos, d);
            }
            ParsedShred::Code(c) => {
                let base = *self.fec_set_index.get_or_insert(c.fec_set_index);
                if c.fec_set_index != base {
                    return Err(WireError::InvalidShred("mismatched fec_set_index".into()));
                }
                self.num_data.get_or_insert(usize::from(c.num_data_shreds));
                self.num_code.get_or_insert(usize::from(c.num_code_shreds));
                self.shard_len.get_or_insert(c.raw_erasure_shard.len());
                self.code_shreds.insert(usize::from(c.position), c);
            }
        }
        Ok(())
    }

    /// Returns ordered data shreds for the FEC set, performing Reed-Solomon recovery when needed.
    pub fn try_recover(&self) -> WireResult<Option<Vec<DataShred>>> {
        let Some(num_data) = self.num_data else {
            return Ok(None);
        };
        if self.data_shreds.len() == num_data {
            return Ok(Some(self.data_shreds.values().cloned().collect()));
        }
        let Some(num_code) = self.num_code else {
            return Ok(None);
        };
        if self.data_shreds.len() + self.code_shreds.len() < num_data {
            return Ok(None);
        }
        let shard_len = self
            .shard_len
            .ok_or_else(|| WireError::FecError("missing shard length".into()))?;

        let mut shards: Vec<Option<Vec<u8>>> = vec![None; num_data + num_code];
        for (&pos, d) in &self.data_shreds {
            if pos < num_data {
                shards[pos] = Some(d.raw_erasure_shard.clone());
            }
        }
        for (&pos, c) in &self.code_shreds {
            if pos < num_code {
                shards[num_data + pos] = Some(c.raw_erasure_shard.clone());
            }
        }

        let rs = cached_reed_solomon(num_data, num_code)?;
        rs.reconstruct(&mut shards)
            .map_err(|e| WireError::FecError(e.to_string()))?;

        let mut out = Vec::with_capacity(num_data);
        for (pos, maybe_shard) in shards.into_iter().take(num_data).enumerate() {
            if let Some(existing) = self.data_shreds.get(&pos) {
                out.push(existing.clone());
                continue;
            }
            let shard =
                maybe_shard.ok_or_else(|| WireError::FecError("missing recovered shard".into()))?;
            if shard.len() != shard_len {
                return Err(WireError::FecError(
                    "recovered shard length mismatch".into(),
                ));
            }
            let mut full = vec![0u8; SIZE_OF_DATA_PAYLOAD];
            full[SIZE_OF_SIGNATURE..SIZE_OF_SIGNATURE + shard.len()].copy_from_slice(&shard);
            match ParsedShred::parse(&full)? {
                ParsedShred::Data(d) => out.push(d),
                ParsedShred::Code(_) => {
                    return Err(WireError::FecError("recovered shard parsed as code".into()));
                }
            }
        }
        Ok(Some(out))
    }
}

/// Builds a valid Merkle FEC set (`num_data` data shreds + `num_code` Reed-Solomon coding shreds) for tests.
pub fn build_test_fec_set(
    slot: u64,
    fec_set_index: u32,
    payload: &[u8],
    num_data: usize,
    num_code: usize,
) -> Vec<Vec<u8>> {
    let data_variant = ShredVariant::MerkleData {
        proof_size: 6,
        chained: true,
        resigned: false,
    };
    let code_variant = ShredVariant::MerkleCode {
        proof_size: 6,
        chained: true,
        resigned: false,
    };
    let body_cap = data_variant.end_of_body() - SIZE_OF_DATA_HEADERS;
    let chunk_size = payload.len().div_ceil(num_data).clamp(1, body_cap);

    let mut data_packets = Vec::with_capacity(num_data);
    let mut shards: Vec<Vec<u8>> = Vec::with_capacity(num_data + num_code);

    for i in 0..num_data {
        let mut pkt = vec![0u8; SIZE_OF_DATA_PAYLOAD];
        pkt[64] = data_variant.to_byte();
        pkt[65..73].copy_from_slice(&slot.to_le_bytes());
        pkt[73..77].copy_from_slice(&(fec_set_index + i as u32).to_le_bytes());
        pkt[77..79].copy_from_slice(&1u16.to_le_bytes());
        pkt[79..83].copy_from_slice(&fec_set_index.to_le_bytes());
        pkt[83..85].copy_from_slice(&1u16.to_le_bytes());
        pkt[85] = if i + 1 == num_data {
            FLAG_LAST_SHRED_IN_SLOT
        } else {
            0
        };
        let start = (i * chunk_size).min(payload.len());
        let end = ((i + 1) * chunk_size).min(payload.len());
        let slice = &payload[start..end];
        let size = (SIZE_OF_DATA_HEADERS + slice.len()) as u16;
        pkt[86..88].copy_from_slice(&size.to_le_bytes());
        pkt[SIZE_OF_DATA_HEADERS..SIZE_OF_DATA_HEADERS + slice.len()].copy_from_slice(slice);
        let root_start = data_variant.end_of_body();
        pkt[root_start..root_start + 32].copy_from_slice(Hash::new([0x42; 32]).as_bytes());

        shards.push(pkt[SIZE_OF_SIGNATURE..data_variant.end_of_body()].to_vec());
        data_packets.push(pkt);
    }

    let shard_len = data_variant.erasure_shard_len();
    for _ in 0..num_code {
        shards.push(vec![0u8; shard_len]);
    }
    let rs = cached_reed_solomon(num_data, num_code).expect("valid RS params");
    rs.encode(&mut shards).expect("RS encode");

    let mut all = data_packets;
    for (pos, code_shard) in shards.into_iter().skip(num_data).enumerate() {
        let mut pkt = vec![0u8; SIZE_OF_CODE_PAYLOAD];
        pkt[64] = code_variant.to_byte();
        pkt[65..73].copy_from_slice(&slot.to_le_bytes());
        pkt[73..77].copy_from_slice(&(fec_set_index + pos as u32).to_le_bytes());
        pkt[77..79].copy_from_slice(&1u16.to_le_bytes());
        pkt[79..83].copy_from_slice(&fec_set_index.to_le_bytes());
        pkt[83..85].copy_from_slice(&(num_data as u16).to_le_bytes());
        pkt[85..87].copy_from_slice(&(num_code as u16).to_le_bytes());
        pkt[87..89].copy_from_slice(&(pos as u16).to_le_bytes());
        pkt[SIZE_OF_CODE_HEADERS..SIZE_OF_CODE_HEADERS + code_shard.len()]
            .copy_from_slice(&code_shard);
        let root_start = code_variant.end_of_body();
        pkt[root_start..root_start + 32].copy_from_slice(Hash::new([0x42; 32]).as_bytes());
        all.push(pkt);
    }
    all
}
