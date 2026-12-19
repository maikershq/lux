//! Bubblegum V1 stores the verified collection inside MetadataArgs, not a separate hash.
//! Attempt only the common original-token, no-uses encoding. Incomplete DAS projections
//! can still prove ownership but never establish a collection by themselves.
use lux_wire::types::Pubkey;
use serde_json::Value;

use crate::{key, proof::hash};

fn byte(v: &Value) -> Option<u8> {
    u8::try_from(v.as_u64()?).ok()
}

pub fn matches_v1(a: &Value, collection: Pubkey, data: Pubkey) -> bool {
    // DAS can project the same NFT standard whether the optional byte was present or absent.
    [true, false]
        .into_iter()
        .any(|standard| v1_data(a, collection, standard) == Some(data))
}

fn v1_data(a: &Value, collection: Pubkey, standard: bool) -> Option<Pubkey> {
    let mut b = Vec::new();
    let content = &a["content"];
    for field in [
        &content["metadata"]["name"],
        &content["metadata"]["symbol"],
        &content["json_uri"],
    ] {
        let text = field.as_str()?;
        if text.len() > 2048 {
            return None;
        }
        b.extend((text.len() as u32).to_le_bytes());
        b.extend(text.as_bytes());
    }
    let royalty = &a["royalty"];
    let fee = u16::try_from(royalty["basis_points"].as_u64()?)
        .ok()?
        .to_le_bytes();
    b.extend(fee);
    b.push(royalty["primary_sale_happened"].as_bool()? as u8);
    b.push(a["mutable"].as_bool()? as u8);
    match &a["supply"]["edition_nonce"] {
        Value::Null => b.push(0),
        n => b.extend([1, byte(n)?]),
    }
    if standard {
        b.extend([1, 0]);
    } else {
        b.push(0);
    }
    b.extend([1, 1]); // Some(collection), verified
    b.extend(collection.0);
    b.extend([0, 0]); // No uses, original Token program
    let creators = a["creators"].as_array()?;
    if creators.len() > 16 {
        return None;
    }
    b.extend((creators.len() as u32).to_le_bytes());
    for creator in creators {
        b.extend(key(&creator["address"]).ok()?.0);
        b.push(creator["verified"].as_bool()? as u8);
        b.push(byte(&creator["share"])?);
    }
    Some(hash(&[&hash(&[&b]).0, &fee]))
}
