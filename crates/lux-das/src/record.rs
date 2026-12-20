//! Durable rows. The asset column is either a packed BLOB or a pre-upgrade JSON TEXT.
use crate::{Error, events::Change, packed};
use lux_wire::types::Pubkey;
use rusqlite::{Connection, Row, params, types::ValueRef};
use serde_json::Value;

fn address(row: &Row<'_>, column: usize) -> Result<Pubkey, Error> {
    row.get::<_, String>(column)?
        .parse()
        .map_err(|_| Error::Storage)
}

// Columns: asset, id, owner, grp. Read by reference so large hints are copied only once.
pub fn asset(row: &Row<'_>, tree: Pubkey, index: u32) -> Result<Option<Value>, Error> {
    match row.get_ref(0)? {
        ValueRef::Null => Ok(None),
        ValueRef::Text(s) => Ok(Some(serde_json::from_slice(s).map_err(|_| Error::Storage)?)),
        ValueRef::Blob(b) => {
            let group = match row.get_ref(3)? {
                ValueRef::Null => None,
                _ => Some(address(row, 3)?),
            };
            packed::decode(b, tree, index, address(row, 1)?, address(row, 2)?, group).map(Some)
        }
        _ => Err(Error::Storage),
    }
}

pub(crate) fn carry_metadata(dst: &mut Value, src: &Value) {
    if dst["compression"]["data_hash"] != src["compression"]["data_hash"] {
        return;
    }
    if dst["content"]["json_uri"].is_null() && !src["content"]["json_uri"].is_null() {
        for name in ["content", "creators", "royalty", "mutable", "supply"] {
            if let Some(value) = src.get(name) {
                dst[name] = value.clone()
            }
        }
    }
    if dst["grouping"][0].is_null()
        && !src["grouping"][0].is_null()
        && dst["compression"]["collection_hash"] == src["compression"]["collection_hash"]
    {
        dst["grouping"] = src["grouping"].clone();
    }
}

pub fn apply(db: &Connection, t: i64, tree: Pubkey, change: Change) -> Result<(i64, bool), Error> {
    let Change {
        seq,
        index,
        hash,
        asset: incoming,
    } = change;
    let (old_seq, old) = {
        let mut stmt =
            db.prepare_cached("SELECT asset,id,owner,grp,seq FROM leaf WHERE t=? AND pos=?")?;
        let mut q = stmt.query(params![t, index])?;
        if let Some(r) = q.next()? {
            (r.get::<_, u64>(4)?, asset(r, tree, index)?)
        } else {
            (0, None)
        }
    };
    let live = old.is_some();
    let newer = seq > old_seq;
    let (mut current, hint) = if newer {
        (incoming, old)
    } else {
        (old, incoming)
    };
    if let (Some(a), Some(h)) = (&mut current, hint) {
        carry_metadata(a, &h)
    }
    let blob = current.as_ref().map(packed::encode).transpose()?;
    if newer
        && blob
            .as_ref()
            .map_or_else(|| hash.0 != [0; 32], |b| b[..32] != hash.0)
    {
        return Err(Error::Proof);
    }
    let r = current.as_ref().unwrap_or(&Value::Null);
    db.prepare_cached(
        "INSERT OR REPLACE INTO leaf(t,pos,seq,id,owner,grp,asset) VALUES(?,?,?,?,?,?,?)",
    )?
    .execute(params![
        t,
        index,
        seq.max(old_seq),
        r["id"].as_str(),
        r["ownership"]["owner"].as_str(),
        r["grouping"][0]["group_value"].as_str(),
        blob
    ])?;
    Ok((i64::from(current.is_some()) - i64::from(live), newer))
}
