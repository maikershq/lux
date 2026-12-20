//! SQLite leaf projection. Raw commitment first for tile reads, then format,
//! presence bits, hashes, optional fields and a checksum bound to the SQL row.
//! Only encode the closed event schema. Reject additions until explicitly mapped.
use lux_wire::types::Pubkey;
use serde_json::{Value, json};

use crate::{Error, proof::hash};

const FORMAT: u8 = 1;
const V2: u8 = 1;
const HAS_DELEGATE_FIELD: u8 = 2;
const DELEGATED: u8 = 4;
const NAME: u8 = 8;
const MINT: u8 = 16;
const DETAILS: u8 = 32;
const EDITION: u8 = 64;

fn ensure(valid: bool) -> Result<(), Error> {
    valid.then_some(()).ok_or(Error::Storage)
}

fn fields(v: &Value, n: usize) -> Result<(), Error> {
    ensure(v.as_object().is_some_and(|o| o.len() == n))
}

fn key(v: &Value) -> Result<Pubkey, Error> {
    crate::key(v).map_err(|_| Error::Storage)
}

fn number<T: TryFrom<u64>>(v: &Value) -> Result<T, Error> {
    v.as_u64()
        .and_then(|n| n.try_into().ok())
        .ok_or(Error::Storage)
}

fn boolean(v: &Value) -> Result<u8, Error> {
    v.as_bool().map(u8::from).ok_or(Error::Storage)
}

fn text(out: &mut Vec<u8>, v: &Value, max: usize) -> Result<(), Error> {
    let s = v
        .as_str()
        .filter(|s| s.len() <= max)
        .ok_or(Error::Storage)?;
    out.extend((s.len() as u16).to_le_bytes());
    out.extend(s.as_bytes());
    Ok(())
}

// Detect accidental corruption, including changes to unauthenticated display hints.
// Leaf authentication still happens in Path::parse.
fn checksum(
    data: &[u8],
    tree: Pubkey,
    index: u32,
    id: Pubkey,
    owner: Pubkey,
    group: Option<Pubkey>,
) -> [u8; 8] {
    let digest = hash(&[
        data,
        &tree.0,
        &index.to_le_bytes(),
        &id.0,
        &owner.0,
        group.as_ref().map_or(&[][..], |g| &g.0),
    ]);
    digest.0[..8].try_into().unwrap()
}

fn details(out: &mut Vec<u8>, a: &Value) -> Result<(), Error> {
    let royalty = &a["royalty"];
    fields(royalty, 2)?;
    let fee: u16 = number(&royalty["basis_points"])?;
    ensure(fee <= 10_000)?;
    out.extend(fee.to_le_bytes());
    out.push(boolean(&royalty["primary_sale_happened"])?);
    out.push(boolean(&a["mutable"])?);
    fields(&a["supply"], 1)?;
    let nonce = a["supply"].get("edition_nonce").ok_or(Error::Storage)?;
    if !nonce.is_null() {
        out[33] |= EDITION;
        out.push(number(nonce)?);
    }
    let creators = a["creators"].as_array().ok_or(Error::Storage)?;
    ensure(creators.len() <= 16)?;
    out.push(creators.len() as u8);
    for c in creators {
        fields(c, 3)?;
        out.extend(key(&c["address"])?.0);
        out.push(boolean(&c["verified"])?);
        let share = number(&c["share"])?;
        ensure(share <= 100)?;
        out.push(share);
    }
    Ok(())
}

pub(crate) fn encode(a: &Value) -> Result<Vec<u8>, Error> {
    let c = &a["compression"];
    let own = &a["ownership"];
    let content = &a["content"];
    let meta = &content["metadata"];
    let mut out = Vec::with_capacity(256);
    ensure(c["compressed"] == true && a["burnt"] == false)?;
    out.extend(key(&c["asset_hash"])?.0);
    out.extend([FORMAT, 0]);
    out.extend(key(&c["data_hash"])?.0);
    out.extend(key(&c["creator_hash"])?.0);
    match a["interface"].as_str() {
        Some("V1_NFT") => fields(c, 6)?,
        Some("MplBubblegumV2") => {
            fields(c, 9)?;
            out[33] |= V2;
            out.extend(key(&c["collection_hash"])?.0);
            out.extend(key(&c["asset_data_hash"])?.0);
            out.push(number(&c["flags"])?);
        }
        _ => return Err(Error::Storage),
    }
    if let Some(delegate) = own.get("delegate") {
        out[33] |= HAS_DELEGATE_FIELD;
        if !delegate.is_null() {
            out[33] |= DELEGATED;
            out.extend(key(delegate)?.0);
        }
    }
    fields(own, 1 + usize::from(own.get("delegate").is_some()))?;
    if let Some(name) = meta.get("name") {
        out[33] |= NAME;
        text(&mut out, name, 256)?;
    }
    if let Some(uri) = content.get("json_uri") {
        ensure(out[33] & NAME != 0)?;
        fields(content, 2)?;
        fields(meta, 2)?;
        out[33] |= MINT;
        text(&mut out, &meta["symbol"], 64)?;
        text(&mut out, uri, 2048)?;
    } else {
        fields(content, 1)?;
        fields(meta, usize::from(out[33] & NAME != 0))?;
    }
    if a.get("royalty").is_some() {
        ensure(out[33] & (V2 | MINT) == MINT)?;
        fields(a, 11)?;
        out[33] |= DETAILS;
        details(&mut out, a)?;
    } else {
        fields(a, 7)?;
    }
    let group = match a["grouping"].as_array().map(Vec::as_slice) {
        Some([]) => None,
        Some([g]) => {
            fields(g, 3)?;
            ensure(g["group_key"] == "collection" && g["verified"] == true)?;
            Some(key(&g["group_value"])?)
        }
        _ => return Err(Error::Storage),
    };
    out.extend(checksum(
        &out,
        key(&c["tree"])?,
        number(&c["leaf_id"])?,
        key(&a["id"])?,
        key(&own["owner"])?,
        group,
    ));
    Ok(out)
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn byte(&mut self) -> Result<u8, Error> {
        self.0.split_off_first().copied().ok_or(Error::Storage)
    }

    fn flag(&mut self) -> Result<bool, Error> {
        let value = self.byte()?;
        ensure(value <= 1)?;
        Ok(value != 0)
    }

    fn word(&mut self) -> Result<u16, Error> {
        Ok(u16::from_le_bytes([self.byte()?, self.byte()?]))
    }

    fn key(&mut self) -> Result<Pubkey, Error> {
        Pubkey::from_slice(self.0.split_off(..32).ok_or(Error::Storage)?)
            .map_err(|_| Error::Storage)
    }

    fn text(&mut self, max: usize) -> Result<Value, Error> {
        let n = usize::from(self.word()?);
        ensure(n <= max)?;
        let bytes = self.0.split_off(..n).ok_or(Error::Storage)?;
        Ok(Value::from(
            std::str::from_utf8(bytes).map_err(|_| Error::Storage)?,
        ))
    }

    fn details(&mut self, a: &mut Value, edition: bool) -> Result<(), Error> {
        let fee = self.word()?;
        ensure(fee <= 10_000)?;
        a["royalty"] = json!({"basis_points":fee,"primary_sale_happened":self.flag()?});
        a["mutable"] = json!(self.flag()?);
        let nonce = edition.then(|| self.byte()).transpose()?;
        a["supply"] = json!({"edition_nonce":nonce});
        let count = self.byte()?;
        ensure(count <= 16)?;
        let mut creators = Vec::new();
        for _ in 0..count {
            let address = self.key()?;
            let verified = self.flag()?;
            let share = self.byte()?;
            ensure(share <= 100)?;
            creators.push(json!({"address":address,"verified":verified,"share":share}));
        }
        a["creators"] = Value::Array(creators);
        Ok(())
    }
}

pub(crate) fn decode(
    bytes: &[u8],
    tree: Pubkey,
    index: u32,
    id: Pubkey,
    owner: Pubkey,
    group: Option<Pubkey>,
) -> Result<Value, Error> {
    ensure((106..=4096).contains(&bytes.len()))?;
    let (data, tag) = bytes.split_at(bytes.len() - 8);
    ensure(tag == checksum(data, tree, index, id, owner, group))?;
    let mut r = Reader(data);
    let leaf = r.key()?;
    ensure(r.byte()? == FORMAT)?;
    let bits = r.byte()?;
    let has = |mask| bits & mask != 0;
    ensure(
        !has(128)
            && (!has(DELEGATED) || has(HAS_DELEGATE_FIELD))
            && (!has(MINT) || has(NAME))
            && (!has(EDITION) || has(DETAILS))
            && (!has(DETAILS) || (has(MINT) && !has(V2))),
    )?;
    let mut compression = json!({"compressed":true,"tree":tree,"leaf_id":index,
        "asset_hash":leaf,"data_hash":r.key()?,"creator_hash":r.key()?});
    if has(V2) {
        compression["collection_hash"] = json!(r.key()?);
        compression["asset_data_hash"] = json!(r.key()?);
        compression["flags"] = json!(r.byte()?);
    }
    let mut a = json!({"id":id,"interface":if has(V2) {"MplBubblegumV2"} else {"V1_NFT"},
        "compression":compression,"burnt":false,"ownership":{"owner":owner},
        "grouping":[],"content":{"metadata":{}}});
    if has(HAS_DELEGATE_FIELD) {
        a["ownership"]["delegate"] = json!(has(DELEGATED).then(|| r.key()).transpose()?);
    }
    if has(NAME) {
        a["content"]["metadata"]["name"] = r.text(256)?;
    }
    if has(MINT) {
        a["content"]["metadata"]["symbol"] = r.text(64)?;
        a["content"]["json_uri"] = r.text(2048)?;
    }
    if has(DETAILS) {
        r.details(&mut a, has(EDITION))?;
    }
    if let Some(k) = group {
        a["grouping"] = json!([{"group_key":"collection","group_value":k,"verified":true}]);
    }
    ensure(r.0.is_empty())?;
    Ok(a)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TREE: Pubkey = Pubkey([1; 32]);
    const ID: Pubkey = Pubkey([2; 32]);
    const OWNER: Pubkey = Pubkey([3; 32]);
    const GROUP: Pubkey = Pubkey([4; 32]);

    fn sample() -> Value {
        json!({"id":ID,"interface":"V1_NFT","burnt":false,"ownership":{"owner":OWNER},
            "content":{"metadata":{"name":"Offline sample"}},"grouping":[],
            "compression":{"tree":TREE,"leaf_id":7,"compressed":true,"asset_hash":Pubkey([5;32]),
                "data_hash":Pubkey([6;32]),"creator_hash":Pubkey([7;32])}})
    }

    fn check(a: &Value, group: Option<Pubkey>) {
        let bytes = encode(a).unwrap();
        assert_eq!(&bytes[..32], &[5; 32]);
        assert!(bytes.len() < a.to_string().len() / 2);
        assert_eq!(&decode(&bytes, TREE, 7, ID, OWNER, group).unwrap(), a);
    }

    #[test]
    fn scale_transfer_and_v2_mint() {
        let mut a = sample();
        check(&a, None);
        a["content"] = json!({"metadata":{}});
        a["ownership"]["delegate"] = Value::Null;
        check(&a, None);
        a["ownership"]["delegate"] = json!(Pubkey([8; 32]));
        a["interface"] = json!("MplBubblegumV2");
        a["compression"]["collection_hash"] = json!(Pubkey([9; 32]));
        a["compression"]["asset_data_hash"] = json!(Pubkey([10; 32]));
        a["compression"]["flags"] = json!(255);
        check(&a, None);
        a["grouping"] = json!([{"group_key":"collection","group_value":GROUP,"verified":true}]);
        check(&a, Some(GROUP));
        a["content"] = json!({"metadata":{"name":"","symbol":"✨"},"json_uri":"ipfs://x"});
        check(&a, Some(GROUP));
    }

    #[test]
    fn v1_collection_preimage_with_and_without_verification() {
        let mut a = sample();
        a["ownership"]["delegate"] = Value::Null;
        a["content"] = json!({"metadata":{"name":"N","symbol":""},"json_uri":""});
        a["mutable"] = json!(true);
        a["royalty"] = json!({"basis_points":10000,"primary_sale_happened":false});
        a["supply"] = json!({"edition_nonce":null});
        a["creators"] = json!([{"address":ID,"verified":false,"share":0},
            {"address":OWNER,"verified":true,"share":100}]);
        check(&a, None);
        a["grouping"] = json!([{"group_key":"collection","group_value":GROUP,"verified":true}]);
        check(&a, Some(GROUP));
        a["supply"]["edition_nonce"] = json!(255);
        check(&a, Some(GROUP));
    }

    #[test]
    fn rejects_unknown_fields_damaged_payloads_and_wrong_row_keys() {
        let mut a = sample();
        let mut bytes = encode(&a).unwrap();
        let read = |b: &[u8]| decode(b, TREE, 7, ID, OWNER, None);
        for n in 0..bytes.len() {
            assert!(read(&bytes[..n]).is_err());
            bytes[n] ^= 1;
            assert!(read(&bytes).is_err());
            bytes[n] ^= 1;
        }
        assert!(decode(&bytes, TREE, 7, ID, OWNER, Some(GROUP)).is_err());
        bytes.push(0);
        assert!(read(&bytes).is_err());
        a["content"]["metadata"]["future"] = json!(1);
        assert!(encode(&a).is_err());
    }
}
