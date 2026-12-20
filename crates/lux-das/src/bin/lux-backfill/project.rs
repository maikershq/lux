//! Convert a finalized SQD block to the RPC subset consumed by the archive importer.
use lux_wire::types::{Hash, Pubkey, Signature};
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::{self, ErrorKind};

pub const PROGRAM: &str = "BGUMAp9Gq7iTEuizy4pqaxsTyUCBK68MDfK752saRPUY";
const MAX_OUTPUT: usize = 8 << 20;
const MAX_LINE: usize = 256 << 10;

fn invalid() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "invalid SQD block or invocation")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Header<'a> {
    pub number: u64,
    pub hash: &'a str,
    pub parent_number: u64,
    pub parent_hash: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Transaction<'a> {
    transaction_index: u32,
    #[serde(borrow)]
    signatures: Vec<&'a str>,
    err: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Instruction<'a> {
    transaction_index: u32,
    instruction_address: Vec<u8>,
    is_committed: bool,
    program_id: &'a str,
    #[serde(borrow)]
    accounts: Vec<&'a str>,
    data: &'a str,
}

#[derive(Deserialize)]
struct Block<'a> {
    #[serde(borrow)]
    header: Header<'a>,
    #[serde(default, borrow)]
    transactions: Vec<Transaction<'a>>,
    #[serde(default, borrow)]
    instructions: Vec<Instruction<'a>>,
}

fn index<'a>(keys: &mut Vec<&'a str>, key: &'a str) -> io::Result<usize> {
    if let Some(i) = keys.iter().position(|&s| s == key) {
        return Ok(i);
    }
    if keys.len() >= 256 || key.len() > 44 || key.parse::<Pubkey>().is_err() {
        return Err(invalid());
    }
    keys.push(key);
    Ok(keys.len() - 1)
}

// The selector can omit unrelated siblings of a root. Within that root, all
// descendants must appear in depth-first order with zero-based sibling indices.
fn follows(previous: &[u8], path: &[u8]) -> bool {
    if let Some(tail) = path.strip_prefix(previous) {
        return tail == [0];
    }
    let Some((&child, parent)) = path.split_last() else {
        return false;
    };
    previous.starts_with(parent)
        && previous.get(parent.len()).and_then(|i| i.checked_add(1)) == Some(child)
}

// A well-formed path prefix alone cannot reveal a dropped final log. For
// known mints require the change log, and check known compression mutations
// even when the caller uses a different Bubblegum instruction (e.g. burn).
fn evidence(group: &[Instruction<'_>]) -> io::Result<()> {
    let root = &group[0];
    let bytes = |s: &str| bs58::decode(s).into_vec().map_err(|_| invalid());
    let data = bytes(root.data)?;
    if root.accounts.is_empty() || data.len() < 8 {
        return Err(invalid());
    }
    // mint_v1, mint_to_collection_v1 and mint_v2, as in mint.rs.
    let mint = matches!(
        data[..8],
        [145, 98, 192, 118, 184, 147, 118, 104]
            | [153, 18, 178, 47, 197, 158, 86, 15]
            | [120, 121, 23, 146, 173, 110, 199, 205]
    );
    let depth = root.instruction_address.len();
    let mut logged = false;
    for (i, ix) in group.iter().enumerate() {
        if ix.instruction_address.len() != depth + 1 {
            continue;
        }
        let noop = match ix.program_id {
            "cmtDvXumGCrqC1Age74AVPhSRVXJMd8PJS91L8KbNCK" => {
                "noopb9bkMVfRPU8AsbpTUg8AQkHtKwMYZiFUjNRtMmV"
            }
            "mcmt6YrQEMKw8Mw43FmpRLmf7BqRnFMKmAcbxE3xkAW" => {
                "mnoopTCrg4p8ry25e4bcWA9XZjbNjMTfgYVGGEdRsf3"
            }
            _ => continue,
        };
        // Anchor append, replace_leaf and insert_or_append.
        let data = bytes(ix.data)?;
        if matches!(
            data.get(..8).ok_or_else(invalid)?,
            [149, 120, 18, 222, 236, 225, 88, 203]
                | [204, 165, 76, 100, 73, 147, 0, 128]
                | [6, 42, 50, 190, 51, 109, 178, 168]
        ) {
            let child = group.get(i + 1).ok_or_else(invalid)?;
            if child.instruction_address.len() != depth + 2
                || child.program_id != noop
                || !child.data.starts_with("11")
                || child.data.len() < 86
                || ix.accounts.is_empty()
            {
                return Err(invalid());
            }
            logged = true;
        }
    }
    if mint && !logged {
        return Err(invalid());
    }
    Ok(())
}

fn base58(s: &str) -> bool {
    s.bytes().all(|b| {
        matches!(b, b'1'..=b'9' | b'A'..=b'H' | b'J'..=b'N'
        | b'P'..=b'Z' | b'a'..=b'k' | b'm'..=b'z')
    })
}

fn project(slot: u64, tx: &Transaction<'_>, calls: &[Instruction<'_>]) -> io::Result<Value> {
    let mut keys = Vec::new();
    let mut outer = Vec::new();
    let mut groups = Vec::new();
    let mut previous: &[u8] = &[];
    let mut root: &[u8] = &[];
    let mut inner = Vec::new();
    let mut start = 0;
    for (pos, ix) in calls.iter().enumerate() {
        let path = ix.instruction_address.as_slice();
        if path <= previous
            || path.len() > 255
            || ix.accounts.len() > 256
            || ix.is_committed != tx.err.is_null()
            || ix.data.len() > 4096
            || !base58(ix.data)
        {
            return Err(invalid());
        }
        let first = root.is_empty() || !path.starts_with(root);
        if first {
            if ix.program_id != PROGRAM || outer.len() >= 256 {
                return Err(invalid());
            }
            if !outer.is_empty() {
                if tx.err.is_null() {
                    evidence(&calls[start..pos])?;
                }
                start = pos;
                groups.push(json!({"index":outer.len()-1, "instructions":inner}));
                inner.clear();
            }
            root = path;
        } else if !follows(previous, path) {
            return Err(invalid());
        }
        let program = index(&mut keys, ix.program_id)?;
        let accounts = ix
            .accounts
            .iter()
            .map(|k| index(&mut keys, k))
            .collect::<io::Result<Vec<_>>>()?;
        let instruction = json!({"programIdIndex":program, "accounts":accounts,
            "data":ix.data,"stackHeight":1+path.len()-root.len()});
        if first {
            outer.push(instruction);
        } else {
            inner.push(instruction);
        }
        previous = path;
    }
    if tx.err.is_null() {
        evidence(&calls[start..])?;
    }
    groups.push(json!({"index":outer.len()-1,"instructions":inner}));
    Ok(
        json!({"slot":slot, "transaction":{"signatures":tx.signatures,
        "message":{"accountKeys":keys, "instructions":outer}},
        "meta":{"err":null,"innerInstructions":groups}}),
    )
}

fn append<'a>(input: Block<'a>, out: &mut Vec<u8>) -> io::Result<(Header<'a>, u64)> {
    let slot = input.header.number;
    if [input.header.hash, input.header.parent_hash]
        .iter()
        .any(|s| s.len() > 44 || s.parse::<Hash>().is_err())
    {
        return Err(invalid());
    }
    let mut calls = input.instructions.as_slice();
    let mut last = None;
    let mut count = 0;
    for tx in input.transactions {
        let id = tx.transaction_index;
        let n = calls
            .iter()
            .take_while(|ix| ix.transaction_index == id)
            .count();
        if !(1..=512).contains(&n)
            || last.is_some_and(|p| p >= id)
            || !(1..=256).contains(&tx.signatures.len())
            || tx
                .signatures
                .iter()
                .any(|s| s.len() > 88 || s.parse::<Signature>().is_err())
            || !matches!(tx.err, Value::Null | Value::Object(_) | Value::String(_))
        {
            return Err(invalid());
        }
        last = Some(id);
        let row = project(slot, &tx, &calls[..n])?;
        calls = &calls[n..];
        if tx.err.is_null() {
            let start = out.len();
            serde_json::to_writer(&mut *out, &row)?;
            out.push(b'\n');
            if out.len() - start > MAX_LINE || out.len() > MAX_OUTPUT {
                return Err(invalid());
            }
            count += 1;
        }
    }
    if !calls.is_empty() {
        return Err(invalid());
    }
    Ok((input.header, count))
}

pub fn block<'a>(line: &'a [u8], out: &mut Vec<u8>) -> io::Result<(Header<'a>, u64)> {
    if line.len() > MAX_OUTPUT || out.len() > MAX_OUTPUT {
        return Err(invalid());
    }
    let start = out.len();
    let input = serde_json::from_slice(line).map_err(|_| invalid())?;
    append(input, out).inspect_err(|_| out.truncate(start))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TREE: &str = "FTG83dDUReFMssg3YJXzgg76Ei48HuQHRst2exqUD2na";
    const NOOP: &str = "noopb9bkMVfRPU8AsbpTUg8AQkHtKwMYZiFUjNRtMmV";
    const SPL: &str = "cmtDvXumGCrqC1Age74AVPhSRVXJMd8PJS91L8KbNCK";

    fn sample() -> Value {
        let ix = |path: &[u8], program: &str, accounts: &[&str], data: &str| {
            json!({"transactionIndex":31,"instructionAddress":path,"programId":program,
                "accounts":accounts,"data":data,"isCommitted":true})
        };
        json!({
            "header":{"number":123,"hash":TREE,"parentNumber":122,"parentHash":TREE},
            "transactions":[{"transactionIndex":31,"signatures":[Signature([3;64])],"err":null}],
            "instructions":[
                ix(&[1],PROGRAM,&[TREE,TREE],"11111111"),
                ix(&[1,0],NOOP,&[],"12"),
                ix(&[3,2],PROGRAM,&[TREE],"11111112"),
                ix(&[3,2,0],NOOP,&[],"13"),
                ix(&[3,2,1],SPL,&[TREE],"11111111"),
                ix(&[3,2,1,0],NOOP,&[],"113")
            ]
        })
    }

    #[test]
    fn direct_and_cpi_roots_preserve_call_order_accounts_and_heights() {
        let mut out = vec![];
        assert_eq!(
            block(sample().to_string().as_bytes(), &mut out)
                .map(|(h, c)| (h.number, c))
                .unwrap(),
            (123, 1)
        );
        assert_eq!(out.last(), Some(&b'\n'));
        let row: Value = serde_json::from_slice(&out).unwrap();
        let msg = &row["transaction"]["message"];
        assert_eq!(msg["accountKeys"], json!([PROGRAM, TREE, NOOP, SPL]));
        assert_eq!(msg["instructions"][0]["accounts"], json!([1, 1]));
        assert_eq!(msg["instructions"][1]["data"], "11111112");
        let group = &row["meta"]["innerInstructions"][1];
        assert_eq!(group["index"], 1);
        assert_eq!(group["instructions"][1]["stackHeight"], 2);
        assert_eq!(group["instructions"][2]["stackHeight"], 3);
        assert_eq!(group["instructions"][2]["data"], "113");
    }

    #[test]
    fn header_only_and_failed_transactions_emit_nothing() {
        let mut row = sample();
        let mut out = vec![];
        let empty = json!({"header":row["header"]});
        assert_eq!(
            block(empty.to_string().as_bytes(), &mut out)
                .map(|(h, c)| (h.number, c))
                .unwrap(),
            (123, 0)
        );
        row["transactions"][0]["err"] = json!({"InstructionError":[1,"InvalidArgument"]});
        for ix in row["instructions"].as_array_mut().unwrap() {
            ix["isCommitted"] = json!(false);
        }
        assert_eq!(
            block(row.to_string().as_bytes(), &mut out)
                .map(|(h, c)| (h.number, c))
                .unwrap(),
            (123, 0)
        );
        assert!(out.is_empty());
    }

    #[test]
    fn rejects_truncated_mints_and_oversized_transactions_atomically() {
        let mut row = sample();
        let mint = bs58::encode([145, 98, 192, 118, 184, 147, 118, 104]).into_string();
        row["instructions"][2]["data"] = json!(mint);
        row["instructions"].as_array_mut().unwrap().pop();
        let mut out = vec![1];
        assert!(block(row.to_string().as_bytes(), &mut out).is_err());
        assert_eq!(out, [1]);
        let mut row = sample();
        let mut ix = row["instructions"][3].clone();
        ix["data"] = json!("1".repeat(4096));
        for n in 2..68 {
            ix["instructionAddress"] = json!([3, 2, n]);
            row["instructions"].as_array_mut().unwrap().push(ix.clone());
        }
        assert!(block(row.to_string().as_bytes(), &mut out).is_err());
        assert_eq!(out, [1]);
    }

    #[test]
    fn rejects_bad_pairings_incomplete_paths_and_missing_fields() {
        for (ptr, val) in [
            ("/header/hash", json!("bad")),
            ("/transactions/0/signatures", json!([])),
            ("/instructions/0/transactionIndex", json!(30)),
            ("/instructions/0/programId", json!(NOOP)),
            ("/instructions/1/isCommitted", json!(false)),
            ("/instructions/1/accounts", json!(null)),
            ("/instructions/2/data", json!("0")),
            ("/instructions/3/instructionAddress", json!([])),
            ("/instructions/3/instructionAddress", json!([3, 2, 1])),
            ("/instructions/4/instructionAddress", json!([3, 2, 0])),
            ("/instructions/5/instructionAddress", json!([3, 2, 1, 0, 0])),
            ("/instructions/5/instructionAddress", json!([3, 2, 0, 0])),
            ("/instructions", json!([])),
            ("/transactions", json!([])),
        ] {
            let mut row = sample();
            *row.pointer_mut(ptr).unwrap() = val;
            assert!(
                block(row.to_string().as_bytes(), &mut vec![]).is_err(),
                "{ptr}"
            );
        }
        let mut row = sample();
        row["transactions"][0]
            .as_object_mut()
            .unwrap()
            .remove("err");
        assert!(block(row.to_string().as_bytes(), &mut vec![]).is_err());
    }
}
