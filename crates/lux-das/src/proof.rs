//! Rebuild a Bubblegum leaf and its full authentication path. No DAS assertion is a trust anchor.
use std::collections::BTreeMap;

use lux_wire::types::Pubkey;
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};

use crate::{Error, core::Account, key, pda, source::Source};

pub const BUBBLEGUM: &str = "BGUMAp9Gq7iTEuizy4pqaxsTyUCBK68MDfK752saRPUY";
pub const SPL: &str = "cmtDvXumGCrqC1Age74AVPhSRVXJMd8PJS91L8KbNCK";
pub const MPL: &str = "mcmt6YrQEMKw8Mw43FmpRLmf7BqRnFMKmAcbxE3xkAW";
pub const HEADER: usize = 80;
pub const MAX_TREES: usize = 16;

pub(super) fn hash(parts: &[&[u8]]) -> Pubkey {
    let mut h = Keccak256::new();
    for data in parts {
        h.update(data);
    }
    Pubkey(h.finalize().into())
}

fn field(v: &Value) -> Result<Pubkey, Error> {
    key(v).map_err(|_| Error::Proof)
}

pub struct Path {
    pub tree: Pubkey,
    pub root: Pubkey,
    depth: usize,
    version: u8,
    pub proof: Value,
    pub asset: Value,
}

impl Path {
    pub fn parse(id: Pubkey, a: &Value, p: &Value) -> Result<Self, Error> {
        let c = &a["compression"];
        let own = &a["ownership"];
        if field(&a["id"])? != id || c["compressed"] != true || a["burnt"] != false {
            return Err(Error::Proof);
        }
        let tree = field(&c["tree"])?;
        let siblings = p["proof"]
            .as_array()
            .filter(|s| (1..=30).contains(&s.len()))
            .ok_or(Error::Proof)?;
        let depth = siblings.len();
        let base = 1u64 << depth;
        let index = c["leaf_id"]
            .as_u64()
            .filter(|&n| n < base)
            .ok_or(Error::Proof)?;
        let nonce = index.to_le_bytes();
        if field(&p["tree_id"])? != tree
            || p["node_index"] != base + index
            || pda(BUBBLEGUM, &[b"asset", &tree.0, &nonce])? != id
        {
            return Err(Error::Proof);
        }
        let owner = field(&own["owner"])?;
        let delegate = if own["delegate"].is_null() {
            owner
        } else {
            field(&own["delegate"])?
        };
        let version = match a["interface"].as_str() {
            Some("MplBubblegumV2") => 2,
            Some("V1_NFT" | "V1_PRINT" | "V2_NFT") => 1,
            _ => return Err(Error::Proof),
        };
        let data = field(&c["data_hash"])?;
        let creators = field(&c["creator_hash"])?;
        let mut fields = vec![version];
        for k in [id, owner, delegate] {
            fields.extend(k.0);
        }
        fields.extend(nonce);
        fields.extend(data.0);
        fields.extend(creators.0);
        let mut compression = json!({"compressed":true,"tree":tree,"leaf_id":index,
            "data_hash":data,"creator_hash":creators});
        let mut ownership = json!({"owner":owner,"ownership_model":"single","delegated":delegate!=owner,
            "delegate":(delegate!=owner).then_some(delegate)});
        if version == 2 {
            let collection = field(&c["collection_hash"])?;
            let extra = field(&c["asset_data_hash"])?;
            let flags = c["flags"]
                .as_u64()
                .and_then(|f| u8::try_from(f).ok())
                .ok_or(Error::Proof)?;
            fields.extend(collection.0);
            fields.extend(extra.0);
            fields.push(flags);
            compression["collection_hash"] = json!(collection);
            compression["asset_data_hash"] = json!(extra);
            compression["flags"] = json!(flags);
            ownership["frozen"] = json!(flags & 3 != 0);
        }
        let leaf = hash(&[&fields]);
        if field(&c["asset_hash"])? != leaf || field(&p["leaf"])? != leaf {
            return Err(Error::Proof);
        }
        compression["asset_hash"] = json!(leaf);
        let mut root = leaf;
        for (i, s) in siblings.iter().enumerate() {
            let sibling = field(s)?;
            root = if (index >> i) & 1 == 0 {
                hash(&[&root.0, &sibling.0])
            } else {
                hash(&[&sibling.0, &root.0])
            };
        }
        if field(&p["root"])? != root {
            return Err(Error::Proof);
        }
        let proof = json!({"root":root,"tree_id":tree,"node_index":base+index,"leaf":leaf,"proof":siblings});
        let mut asset = json!({"id":id,"interface":if version==2{"MplBubblegumV2"}else{"V1_NFT"},
            "ownership":ownership,"compression":compression,"burnt":false,
            "content":{"metadata":{}},"grouping":[]});
        // Descriptive fields are witness hints, never authorization or collection proofs.
        for (from, to, max) in [
            ("/content/metadata/name", "name", 256),
            ("/content/metadata/symbol", "symbol", 64),
        ] {
            if let Some(s) = a
                .pointer(from)
                .and_then(Value::as_str)
                .filter(|s| s.len() <= max)
            {
                asset["content"]["metadata"][to] = json!(s);
            }
        }
        if let Some(uri) = a["content"]["json_uri"]
            .as_str()
            .filter(|s| s.len() <= 2048)
        {
            asset["content"]["json_uri"] = json!(uri);
        }
        if let Some(group) = a["grouping"]
            .as_array()
            .and_then(|v| v.iter().find(|g| g["group_key"] == "collection"))
        {
            let collection = field(&group["group_value"])?;
            let checked = if version == 2 {
                hash(&[&collection.0]) == field(&c["collection_hash"])?
            } else {
                crate::collection::matches_v1(a, collection, data)
            };
            if version == 2 && !checked {
                return Err(Error::Proof);
            }
            if checked {
                asset["grouping"] =
                    json!([{"group_key":"collection","group_value":collection,"verified":true}]);
            }
        }
        Ok(Self {
            tree,
            root,
            depth,
            version,
            proof,
            asset,
        })
    }

    pub fn verified(mut self, slot: u64) -> Value {
        self.asset["verification"] = json!({"slot":slot,"activeRoot":self.root,"scope":"leaf"});
        self.asset
    }

    pub fn commitment(&self) -> Commitment {
        Commitment {
            tree: self.tree,
            root: self.root,
            depth: self.depth,
            version: self.version,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Commitment {
    pub tree: Pubkey,
    pub root: Pubkey,
    pub depth: usize,
    pub version: u8,
}

impl Commitment {
    pub fn from_header(tree: Pubkey, header: &Account) -> Result<(Self, u64), Error> {
        let b = header.bytes(HEADER)?;
        if b.len() != HEADER {
            return Err(Error::Proof);
        }
        let depth = u32::from_le_bytes(b[6..10].try_into().unwrap()) as usize;
        if !(1..=30).contains(&depth) {
            return Err(Error::Proof);
        }
        let version = match header.owner.as_str() {
            SPL => 1,
            MPL => 2,
            _ => return Err(Error::Proof),
        };
        let c = Self {
            tree,
            root: Pubkey([0; 32]),
            depth,
            version,
        };
        c.offset(header)?;
        Ok((c, u64::from_le_bytes(b[56..64].try_into().unwrap())))
    }

    fn program(&self) -> &'static str {
        if self.version == 1 { SPL } else { MPL }
    }

    fn offset(&self, header: &Account) -> Result<usize, Error> {
        let b = header.bytes(HEADER)?;
        if header.owner != self.program()
            || b.len() != HEADER
            || b[..2] != [1, 0]
            || b[10..42] != pda(BUBBLEGUM, &[&self.tree.0])?.0
        {
            return Err(Error::Proof);
        }
        let capacity = u32::from_le_bytes(b[2..6].try_into().unwrap());
        let depth = u32::from_le_bytes(b[6..10].try_into().unwrap());
        let active = u64::from_le_bytes(b[64..72].try_into().unwrap());
        let used = u64::from_le_bytes(b[72..80].try_into().unwrap());
        if depth as usize != self.depth
            || !capacity.is_power_of_two()
            || capacity > 2048
            || active >= used
            || used > u64::from(capacity)
        {
            return Err(Error::Proof);
        }
        let stride = 40 + 32 * self.depth;
        if header
            .space
            .is_none_or(|n| n < HEADER + (capacity as usize + 1) * stride)
        {
            return Err(Error::Proof);
        }
        Ok(HEADER + active as usize * stride)
    }
}

/// Read the active root only. Bracket offset-dependent reads with identical finalized
/// headers so a rotated ring entry (including wraparound) cannot validate a stale leaf.
pub async fn anchor(source: &Source, paths: &[Path]) -> Result<u64, Error> {
    check(
        source,
        &paths.iter().map(Path::commitment).collect::<Vec<_>>(),
    )
    .await
}

pub async fn check(source: &Source, paths: &[Commitment]) -> Result<u64, Error> {
    check_at(source, paths, 0, None).await
}

pub async fn check_at(
    source: &Source,
    paths: &[Commitment],
    floor: u64,
    expected: Option<&BTreeMap<Pubkey, u64>>,
) -> Result<u64, Error> {
    let mut trees = BTreeMap::new();
    for path in paths {
        let first = trees.entry(path.tree).or_insert(path);
        if first.root != path.root || first.version != path.version || first.depth != path.depth {
            return Err(Error::Proof);
        }
    }
    if trees.is_empty() || trees.len() > MAX_TREES {
        return Err(Error::TooLarge);
    }
    let keys = trees.keys().copied().collect::<Vec<_>>();
    let (headers, start) = source.accounts(&keys, floor, 0, HEADER).await?;
    let mut groups = BTreeMap::<usize, Vec<Pubkey>>::new();
    for (tree, h) in keys.iter().zip(&headers) {
        let header = h.as_ref().ok_or(Error::Proof)?;
        let offset = trees[tree].offset(header)?;
        if let Some(seq) = expected {
            let bytes = header.bytes(HEADER)?;
            if seq.get(tree) != Some(&u64::from_le_bytes(bytes[56..64].try_into().unwrap())) {
                return Err(Error::Changed);
            }
        }
        groups.entry(offset).or_default().push(*tree);
    }
    let mut floor = start;
    for (offset, ids) in groups {
        let (roots, slot) = source.accounts(&ids, start, offset, 32).await?;
        floor = floor.max(slot);
        for (id, root) in ids.iter().zip(roots) {
            let root = root.ok_or(Error::Proof)?;
            if root.owner != trees[id].program() || root.bytes(32)? != trees[id].root.0 {
                return Err(Error::Proof);
            }
        }
    }
    let (end, slot) = source.accounts(&keys, floor, 0, HEADER).await?;
    for (before, after) in headers.into_iter().zip(end) {
        let a = before.ok_or(Error::Proof)?;
        let b = after.ok_or(Error::Proof)?;
        if a.owner != b.owner || a.space != b.space || a.bytes(HEADER)? != b.bytes(HEADER)? {
            return Err(Error::Changed);
        }
    }
    Ok(slot)
}
