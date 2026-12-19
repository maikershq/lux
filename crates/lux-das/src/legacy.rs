//! Token Metadata NFTs. Recheck mint, metadata and balance in one finalized bank.
use std::collections::BTreeMap;

use lux_wire::types::Pubkey;
use serde_json::{Value, json};

use crate::{
    Error,
    core::{Account, PREFIX},
    key, metadata, pda,
    source::{Answer, Source},
};

const TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN22: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const METADATA: &str = "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s";
const ASSOCIATED: &str = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL";

pub fn mint_program(a: &Account) -> Result<Option<&'static str>, Error> {
    let program = match a.owner.as_str() {
        TOKEN => TOKEN,
        TOKEN22 => TOKEN22,
        _ => return Ok(None),
    };
    let b = a.bytes(PREFIX)?;
    if b.len() != 82 && !(program == TOKEN22 && b.get(165) == Some(&1)) {
        return Ok(None);
    }
    if b[36..44] != 1u64.to_le_bytes() || b[44] != 0 || b[45] != 1 {
        return Ok(None);
    }
    for pos in [0, 46] {
        if !matches!(&b[pos..pos + 4], [0 | 1, 0, 0, 0]) {
            return Err(Error::Malformed);
        }
    }
    Ok(Some(program))
}

fn holder(a: &Account, mint: Pubkey, program: &str) -> Result<Value, Error> {
    let b = a.bytes(PREFIX)?;
    if a.owner != program
        || !(b.len() == 165 || program == TOKEN22 && b.get(165) == Some(&2))
        || b[..32] != mint.0
        || b[64..72] != 1u64.to_le_bytes()
        || !matches!(b[108], 1 | 2)
    {
        return Err(Error::Changed);
    }
    let owner = Pubkey(b[32..64].try_into().unwrap());
    let delegate = match &b[72..76] {
        [0, 0, 0, 0] => None,
        [1, 0, 0, 0] => (b[121..129] != [0; 8]).then(|| Pubkey(b[76..108].try_into().unwrap())),
        _ => return Err(Error::Malformed),
    };
    Ok(
        json!({"owner":owner,"ownership_model":"single","frozen":b[108]==2,
            "delegated":delegate.is_some(),"delegate":delegate}),
    )
}

async fn locate(
    source: &Source,
    mint: Pubkey,
    program: &str,
    hint: Option<&Value>,
) -> Result<Pubkey, Error> {
    if let Some(h) = hint {
        if let Ok(k) = key(&h["token_info"]["associated_token_address"]) {
            return Ok(k);
        }
        if let Ok(owner) = key(&h["ownership"]["owner"]) {
            let token: Pubkey = program.parse().map_err(|_| Error::Malformed)?;
            return pda(ASSOCIATED, &[&owner.0, &token.0, &mint.0]);
        }
    }
    let largest: Answer<Value> = source
        .read(
            "getTokenLargestAccounts",
            json!([mint,{"commitment":"finalized"}]),
            16 * 1024,
        )
        .await?;
    let item = largest
        .value
        .iter()
        .find(|i| i["amount"] == "1")
        .ok_or(Error::Changed)?;
    key(&item["address"]).map_err(|_| Error::Malformed)
}

pub async fn read(
    source: &Source,
    mints: &BTreeMap<Pubkey, &str>,
    hints: &BTreeMap<Pubkey, Value>,
    floor: u64,
    out: &mut BTreeMap<Pubkey, Value>,
) -> Result<(), Error> {
    let program: Pubkey = METADATA.parse().map_err(|_| Error::Malformed)?;
    let mut keys = Vec::new();
    // Bound holder discovery even when the index cannot supply token addresses.
    let entries = mints
        .iter()
        .map(|(&id, &token)| (id, token))
        .collect::<Vec<_>>();
    for block in entries.chunks(4) {
        let lookup = async |i: usize| -> Result<Option<[Pubkey; 3]>, Error> {
            let Some(&(id, token)) = block.get(i) else {
                return Ok(None);
            };
            let meta = pda(METADATA, &[b"metadata", &program.0, &id.0])?;
            let account = locate(source, id, token, hints.get(&id)).await?;
            Ok(Some([id, meta, account]))
        };
        let (a, b, c, d) = tokio::try_join!(lookup(0), lookup(1), lookup(2), lookup(3))?;
        for triplet in [a, b, c, d].into_iter().flatten() {
            keys.extend(triplet)
        }
    }
    let (accounts, _) = source.accounts(&keys, floor, 0, PREFIX).await?;
    for ((&mint, &token), rows) in mints.iter().zip(accounts.as_chunks::<3>().0) {
        if mint_program(rows[0].as_ref().ok_or(Error::Changed)?)? != Some(token) {
            return Err(Error::Changed);
        }
        let Some(meta) = &rows[1] else { continue };
        if meta.owner != METADATA {
            return Err(Error::Malformed);
        }
        let Some(mut item) = metadata::decode(mint, &meta.bytes(PREFIX)?)? else {
            continue;
        };
        item["ownership"] = holder(rows[2].as_ref().ok_or(Error::Changed)?, mint, token)?;
        item["burnt"] = json!(false);
        out.insert(mint, item);
    }
    Ok(())
}
