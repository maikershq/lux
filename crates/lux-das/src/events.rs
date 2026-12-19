//! Decode successful Bubblegum calls, pairing a leaf schema with its compression event.
use lux_wire::types::Pubkey;
use serde_json::{Value, json};

use crate::{
    Error, key, mint, pda,
    proof::{self, Commitment, hash},
};

const NOOP: &str = "noopb9bkMVfRPU8AsbpTUg8AQkHtKwMYZiFUjNRtMmV";
const MPL_NOOP: &str = "mnoopTCrg4p8ry25e4bcWA9XZjbNjMTfgYVGGEdRsf3";

pub struct Change {
    pub seq: u64,
    pub index: u32,
    pub hash: Pubkey,
    pub asset: Option<Value>,
}

fn bytes(ix: &Value) -> Result<Vec<u8>, Error> {
    let text = ix["data"]
        .as_str()
        .filter(|s| s.len() <= 4096)
        .ok_or(Error::Malformed)?;
    bs58::decode(text).into_vec().map_err(|_| Error::Malformed)
}
fn pk(b: &[u8]) -> Result<Pubkey, Error> {
    Pubkey::from_slice(b.get(..32).ok_or(Error::Malformed)?).map_err(|_| Error::Malformed)
}
fn word(b: &[u8]) -> u32 {
    u32::from_le_bytes(b[..4].try_into().unwrap())
}

fn leaf(c: Commitment, index: u32, expected: Pubkey, data: &[u8]) -> Result<Value, Error> {
    let v = c.version;
    if data.len() != if v == 1 { 209 } else { 274 }
        || data[..2] != [1, 0]
        || word(&data[2..]) as usize != data.len() - 6
        || data[6..9] != [1, v - 1, v - 1]
    {
        return Err(Error::Proof);
    }
    let body = &data[9..data.len() - 32];
    let id = pk(body)?;
    let owner = pk(&body[32..])?;
    let delegate = pk(&body[64..])?;
    let nonce = u64::from(index).to_le_bytes();
    if body[96..104] != nonce
        || pda(proof::BUBBLEGUM, &[b"asset", &c.tree.0, &nonce])? != id
        || hash(&[&[v], body]) != expected
        || pk(&data[data.len() - 32..])? != expected
    {
        return Err(Error::Proof);
    }
    let mut compression = json!({"compressed":true,"tree":c.tree,"leaf_id":index,"asset_hash":expected,
        "data_hash":pk(&body[104..])?,"creator_hash":pk(&body[136..])?});
    if v == 2 {
        compression["collection_hash"] = json!(pk(&body[168..])?);
        compression["asset_data_hash"] = json!(pk(&body[200..])?);
        compression["flags"] = json!(body[232]);
    }
    Ok(
        json!({"id":id,"interface":if v==1{"V1_NFT"}else{"MplBubblegumV2"},
        "compression":compression,"burnt":false,"ownership":{"owner":owner,"delegate":(delegate!=owner).then_some(delegate)},
        "grouping":[],"content":{"metadata":{}}}),
    )
}

struct Invocation {
    level: u64,
    ix: Vec<u8>,
    accounts: Vec<Pubkey>,
    schema: Option<Vec<u8>>,
    compression: bool,
}

impl Invocation {
    fn change(&mut self, c: Commitment, b: &[u8]) -> Result<Option<Change>, Error> {
        if b.len() < 38 || pk(&b[2..])? != c.tree {
            return Ok(None);
        }
        let n = c.depth + 1;
        if word(&b[34..]) as usize != n || b.len() != 50 + 36 * n {
            return Err(Error::Proof);
        }
        let seq = u64::from_le_bytes(b[b.len() - 12..b.len() - 4].try_into().unwrap());
        if seq == 0 {
            return Ok(None);
        }
        let index = word(&b[b.len() - 4..]);
        let base = 1u32 << c.depth;
        if index >= base {
            return Err(Error::Proof);
        }
        for i in 0..n {
            if word(&b[70 + 36 * i..]) != (base + index) >> i {
                return Err(Error::Proof);
            }
        }
        let hash = pk(&b[38..])?;
        let asset = if hash == Pubkey([0; 32]) {
            None
        } else {
            let schema = self.schema.take().ok_or(Error::Proof)?;
            let mut a = leaf(c, index, hash, &schema)?;
            mint::enrich(&mut a, &self.ix, &self.accounts);
            Some(a)
        };
        Ok(Some(Change {
            seq,
            index,
            hash,
            asset,
        }))
    }
}

fn lookup(keys: &[Pubkey], k: &Value) -> Result<Pubkey, Error> {
    let i = k.as_u64().ok_or(Error::Malformed)?;
    keys.get(i as usize).copied().ok_or(Error::Malformed)
}

pub fn decode(c: Commitment, tx: &Value) -> Result<Vec<Change>, Error> {
    let meta = &tx["meta"];
    if !meta.is_object() || meta.get("err") != Some(&Value::Null) {
        return Err(Error::Malformed);
    }
    let msg = &tx["transaction"]["message"];
    let mut keys = vec![];
    for list in [
        &msg["accountKeys"],
        &meta["loadedAddresses"]["writable"],
        &meta["loadedAddresses"]["readonly"],
    ] {
        if let Some(l) = list.as_array() {
            if keys.len() + l.len() > 256 {
                return Err(Error::Malformed);
            }
            for item in l {
                keys.push(key(item).map_err(|_| Error::Malformed)?)
            }
        }
    }
    let mut out = vec![];
    let (noop, compression) = if c.version == 1 {
        (NOOP, proof::SPL)
    } else {
        (MPL_NOOP, proof::MPL)
    };
    for group in meta["innerInstructions"]
        .as_array()
        .ok_or(Error::Malformed)?
    {
        let i = group["index"]
            .as_u64()
            .filter(|n| *n < 256)
            .ok_or(Error::Malformed)?;
        let outer = &msg["instructions"][i as usize];
        let mut call: Option<Invocation> = None;
        let inner = group["instructions"].as_array().ok_or(Error::Malformed)?;
        for ix in std::iter::once(outer).chain(inner) {
            let program = lookup(&keys, &ix["programIdIndex"])?.to_string();
            let level = if std::ptr::eq(ix, outer) {
                Some(1)
            } else {
                ix["stackHeight"].as_u64()
            };
            if program == proof::BUBBLEGUM {
                let accounts = ix["accounts"]
                    .as_array()
                    .ok_or(Error::Malformed)?
                    .iter()
                    .map(|k| lookup(&keys, k))
                    .collect::<Result<Vec<_>, _>>()?;
                call = if accounts.contains(&c.tree) {
                    Some(Invocation {
                        ix: bytes(ix)?,
                        accounts,
                        level: level.unwrap_or(1),
                        schema: None,
                        compression: false,
                    })
                } else {
                    None
                };
                continue;
            }
            let Some(state) = call.as_mut() else { continue };
            if level.is_some_and(|h| h <= state.level) {
                call = None;
                continue;
            }
            if program == compression {
                state.compression = level.is_none_or(|h| h == state.level + 1)
                    && lookup(&keys, &ix["accounts"][0])? == c.tree;
            } else if program == noop {
                let b = bytes(ix)?;
                if b.starts_with(&[1, 0]) && level.is_none_or(|h| h == state.level + 1) {
                    state.schema = Some(b);
                } else if b.starts_with(&[0, 0])
                    && state.compression
                    && level.is_none_or(|h| h == state.level + 2)
                {
                    if let Some(change) = state.change(c, &b)? {
                        out.push(change)
                    }
                    state.compression = false;
                }
            } else if level == Some(state.level + 1) {
                state.compression = false
            }
        }
    }
    Ok(out)
}
