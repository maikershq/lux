//! Stage finalized JSON transactions from a bounded line stream. Only live root checks publish.
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{BufRead, Read},
};

use lux_wire::types::{Pubkey, Signature};
use serde_json::{Value, json};

use crate::{Error, events, key, proof::Commitment, store::Store};

const MAX_LINE: usize = 256 * 1024;
const BATCH_BYTES: usize = 512 * 1024;
const BATCH_EVENTS: usize = 128;
const BULK_BATCH_BYTES: usize = 16 * 1024 * 1024;
const BULK_BATCH_EVENTS: usize = 16_384;

fn transaction(row: &Value) -> Result<&Value, Error> {
    let tx = if row.get("result").is_some() {
        if row["jsonrpc"] != "2.0"
            || !(row["id"].is_number() || row["id"].is_string())
            || row.get("error").is_some()
        {
            return Err(Error::Malformed);
        }
        &row["result"]
    } else {
        if row.get("error").is_some() || row.get("jsonrpc").is_some() {
            return Err(Error::Malformed);
        }
        row
    };
    let signatures = tx["transaction"]["signatures"]
        .as_array()
        .ok_or(Error::Malformed)?;
    if !(1..=256).contains(&signatures.len())
        || signatures.iter().any(|s| {
            s.as_str()
                .is_none_or(|s| s.len() > 88 || s.parse::<Signature>().is_err())
        })
    {
        return Err(Error::Malformed);
    }
    Ok(tx)
}

fn instruction(ix: &Value, keys: usize) -> Result<(), Error> {
    let valid = |v: &Value| v.as_u64().is_some_and(|i| i < keys as u64);
    if !valid(&ix["programIdIndex"])
        || !ix["accounts"]
            .as_array()
            .is_some_and(|a| a.iter().all(valid))
        || !ix["data"].is_string()
        || (!ix["stackHeight"].is_null()
            && !ix["stackHeight"]
                .as_u64()
                .is_some_and(|h| (1..=255).contains(&h)))
    {
        return Err(Error::Malformed);
    }
    Ok(())
}

fn candidates(
    tx: &Value,
    catalog: &BTreeMap<Pubkey, (Commitment, u64)>,
) -> Result<BTreeSet<Pubkey>, Error> {
    let msg = &tx["transaction"]["message"];
    let meta = &tx["meta"];
    let keys = msg["accountKeys"]
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or(Error::Malformed)?;
    let (writable, readonly) = match meta.get("loadedAddresses") {
        Some(loaded) => (
            loaded["writable"]
                .as_array()
                .ok_or(Error::Malformed)?
                .as_slice(),
            loaded["readonly"]
                .as_array()
                .ok_or(Error::Malformed)?
                .as_slice(),
        ),
        None => (&[][..], &[][..]),
    };
    let n = keys.len() + writable.len() + readonly.len();
    if n > 256 {
        return Err(Error::Malformed);
    }
    let mut trees = BTreeSet::new();
    for value in keys.iter().chain(writable).chain(readonly) {
        let address = key(value).map_err(|_| Error::Malformed)?;
        if catalog.contains_key(&address) {
            trees.insert(address);
        }
    }

    let outer = msg["instructions"].as_array().ok_or(Error::Malformed)?;
    for ix in outer {
        instruction(ix, n)?;
    }
    if !meta["err"].is_null() {
        return Ok(trees);
    }
    for group in meta["innerInstructions"]
        .as_array()
        .ok_or(Error::Malformed)?
    {
        let i = group["index"].as_u64().ok_or(Error::Malformed)?;
        if i >= outer.len() as u64 || i > 255 {
            return Err(Error::Malformed);
        }
        for ix in group["instructions"].as_array().ok_or(Error::Malformed)? {
            instruction(ix, n)?;
        }
    }
    Ok(trees)
}

pub(crate) fn load(
    reader: impl BufRead,
    catalog: &BTreeMap<Pubkey, (Commitment, u64)>,
    db: &mut Store,
) -> Result<Value, Error> {
    load_with_mode(reader, catalog, db, false)
}

pub(crate) fn load_with_mode(
    mut reader: impl BufRead,
    catalog: &BTreeMap<Pubkey, (Commitment, u64)>,
    db: &mut Store,
    bulk: bool,
) -> Result<Value, Error> {
    let max_bytes = if bulk { BULK_BATCH_BYTES } else { BATCH_BYTES };
    let max_events = if bulk {
        BULK_BATCH_EVENTS
    } else {
        BATCH_EVENTS
    };
    let mut line = Vec::new();
    let mut batch = Vec::new();
    let (mut bytes, mut count) = (0, 0);
    let (mut transactions, mut failed, mut events, mut staged, mut max_slot) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    loop {
        line.clear();
        let size = reader
            .by_ref()
            .take(MAX_LINE as u64 + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| Error::Storage)?;
        if size == 0 {
            break;
        }
        if size > MAX_LINE {
            return Err(Error::TooLarge);
        }
        let row: Value = serde_json::from_slice(&line).map_err(|_| Error::Malformed)?;
        let tx = transaction(&row)?;
        let slot = tx["slot"].as_u64().ok_or(Error::Malformed)?;
        let trees = candidates(tx, catalog)?;
        transactions += 1;
        max_slot = max_slot.max(slot);
        match tx["meta"].get("err") {
            Some(Value::Null) => {}
            Some(Value::Object(_) | Value::String(_)) => {
                failed += 1;
                continue;
            }
            _ => return Err(Error::Malformed),
        }

        // Do not split a multi-tree transaction across commits.
        let mut changes = vec![];
        let mut total = 0;
        for tree in trees {
            let (c, target) = catalog[&tree];
            let decoded = events::decode(c, tx)?;
            if decoded.iter().any(|e| e.seq > target) {
                return Err(Error::Changed);
            }
            if !decoded.is_empty() {
                total += decoded.len();
                if total > max_events {
                    return Err(Error::TooLarge);
                }
                changes.push((c, decoded));
            }
        }
        if changes.is_empty() {
            continue;
        }
        if bytes + size > max_bytes || count + total > max_events {
            staged += db.import_with_mode(std::mem::take(&mut batch), bulk)?;
            bytes = 0;
            count = 0;
        }
        batch.extend(changes);
        count += total;
        bytes += size;
        events += total as u64;
    }
    if !batch.is_empty() {
        staged += db.import_with_mode(batch, bulk)?;
    }
    Ok(
        json!({"transactions":transactions,"failed":failed,"events":events,"staged":staged,"maxSlot":max_slot}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine, engine::general_purpose::STANDARD};

    fn fixture(version: u8) -> (Commitment, Vec<Value>) {
        let data = if version == 1 {
            include_str!("../tests/fixtures/replay-v1.json")
        } else {
            include_str!("../tests/fixtures/replay-v2.json")
        };
        let mut f: Value = serde_json::from_str(data).unwrap();
        let root = STANDARD.decode(f["root"].as_str().unwrap()).unwrap();
        let c = Commitment {
            tree: key(&f["tree"]).unwrap(),
            root: Pubkey::from_slice(&root).unwrap(),
            version,
            depth: if version == 1 { 12 } else { 10 },
        };
        (c, std::mem::take(f["transactions"].as_array_mut().unwrap()))
    }

    #[test]
    fn replays_raw_and_wrapped_results_without_publishing() {
        let (c, txs) = fixture(1);
        let mut db = Store::open(":memory:", &[c.tree]).unwrap();
        let catalog = BTreeMap::from([(c.tree, (c, 4))]);
        let mut failed = txs[0].clone();
        failed["meta"]["err"] = json!({"InstructionError":[0,"InvalidArgument"]});
        let mut input = format!("{failed}");
        for (i, tx) in txs.into_iter().enumerate() {
            let row = if i % 2 == 0 {
                tx
            } else {
                json!({"jsonrpc":"2.0","id":i,"result":tx})
            };
            input.push_str(&format!("\n{row}"));
        }
        for staged in [4, 0] {
            let report = load(input.as_bytes(), &catalog, &mut db).unwrap();
            assert_eq!(report["transactions"], 6);
            assert_eq!(report["failed"], 1);
            assert_eq!(report["events"], 4);
            assert_eq!(report["staged"], staged);
            assert_eq!(db.root(c).unwrap(), c.root);
            assert!(db.ready.is_empty());
        }
    }

    #[test]
    fn stages_two_trees_in_one_transaction_using_loaded_addresses() {
        let (a, mut first) = fixture(1);
        let (b, mut second) = fixture(2);
        let mut db = Store::open(":memory:", &[a.tree, b.tree]).unwrap();
        let catalog = BTreeMap::from([(a.tree, (a, 4)), (b.tree, (b, 4))]);
        let tx = &mut first[0];
        let msg = &mut tx["transaction"]["message"];
        let offset = msg["accountKeys"].as_array().unwrap().len() as u64;
        let other = &mut second[0];
        let mut group = other["meta"]["innerInstructions"][0].take();
        let other_msg = &mut other["transaction"]["message"];
        let keys = other_msg["accountKeys"].as_array().unwrap();
        // Keep the first tree static. Load the second tree writable and its programs readonly.
        let mut outer = other_msg["instructions"][1].clone();
        for ix in std::iter::once(&mut outer).chain(group["instructions"].as_array_mut().unwrap()) {
            ix["programIdIndex"] = json!(ix["programIdIndex"].as_u64().unwrap() + offset);
            for k in ix["accounts"].as_array_mut().unwrap() {
                *k = json!(k.as_u64().unwrap() + offset);
            }
        }
        msg["instructions"].as_array_mut().unwrap().push(outer);
        tx["meta"]["loadedAddresses"] = json!({"writable":&keys[..3],"readonly":&keys[3..]});
        tx["meta"]["innerInstructions"]
            .as_array_mut()
            .unwrap()
            .push(group);
        let input = tx.to_string();
        let report = load(input.as_bytes(), &catalog, &mut db).unwrap();
        assert_eq!(report["staged"], 2);
        for tree in [a.tree, b.tree] {
            assert_eq!(db.progress(tree).unwrap().seen, 1);
        }
    }

    #[test]
    fn resumes_after_a_committed_batch_and_a_truncated_record() {
        let (c, mut txs) = fixture(2);
        let mut db = Store::open(":memory:", &[c.tree]).unwrap();
        let catalog = BTreeMap::from([(c.tree, (c, 4))]);
        let mut input = String::new();
        // Three large records force the first two through the byte limit before EOF.
        for tx in &mut txs[..3] {
            tx["meta"]["logMessages"] = json!(["x".repeat(180 * 1024)]);
            input.push_str(&format!("{tx}\n"));
        }
        let truncated = format!("{input}{{");
        assert!(matches!(
            load(truncated.as_bytes(), &catalog, &mut db),
            Err(Error::Malformed)
        ));
        assert_eq!(db.progress(c.tree).unwrap().seen, 2);
        let report = load(input.as_bytes(), &catalog, &mut db).unwrap();
        assert_eq!(report["staged"], 1);
        assert_eq!(db.progress(c.tree).unwrap().seen, 3);
    }

    #[test]
    fn rejects_invalid_or_future_records_before_staging() {
        let (c, mut txs) = fixture(2);
        let mut db = Store::open(":memory:", &[c.tree]).unwrap();
        let catalog = BTreeMap::from([(c.tree, (c, 3))]);
        let tx = &mut txs[0];
        assert!(matches!(
            load(tx.to_string().as_bytes(), &catalog, &mut db),
            Err(Error::Changed)
        ));
        for (pointer, value) in [
            ("/slot", Value::Null),
            ("/meta/loadedAddresses/writable", json!({})),
            (
                "/meta/innerInstructions/0/instructions/0/stackHeight",
                json!(u64::MAX),
            ),
            ("/transaction/message/accountKeys/0", json!("bad")),
            ("/transaction/signatures/0", json!("bad")),
        ] {
            let mut bad = tx.clone();
            *bad.pointer_mut(pointer).unwrap() = value;
            assert!(
                matches!(
                    load(bad.to_string().as_bytes(), &catalog, &mut db),
                    Err(Error::Malformed)
                ),
                "{pointer}"
            );
        }
        for bad in [
            "null",
            r#"{"jsonrpc":"2.0","id":1,"result":null}"#,
            "{",
            "\n",
        ] {
            assert!(matches!(
                load(bad.as_bytes(), &catalog, &mut db),
                Err(Error::Malformed)
            ));
        }
        let mut never_ends = std::io::BufReader::new(std::io::repeat(b' '));
        assert!(matches!(
            load(&mut never_ends, &catalog, &mut db),
            Err(Error::TooLarge)
        ));
        assert_eq!(db.progress(c.tree).unwrap().seen, 0);
    }
}
