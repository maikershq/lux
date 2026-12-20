//! Use finalized account history to locate candidate CAR ranges. Publication
//! still requires every sequence and the current on-chain root.
use crate::{Source, proof::BUBBLEGUM};
use lux_wire::types::Signature;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    io::{Error, Result},
};

fn invalid() -> Error {
    Error::other("incomplete or inconsistent signature history")
}

fn signature(v: &Value) -> Result<Signature> {
    v.as_str()
        .filter(|s| s.len() <= 88)
        .and_then(|s| s.parse().ok())
        .ok_or_else(invalid)
}

// Epoch transitions can produce a real block without transactions. A
// missing or malformed response is never evidence of an empty block.
fn anchor_signature(block: &Value) -> Result<Option<Signature>> {
    block["signatures"]
        .as_array()
        .ok_or_else(invalid)?
        .first()
        .map(signature)
        .transpose()
}

struct Window {
    start: u64,
    end: u64,
    high: u64,
    seen: BTreeSet<[u8; 64]>,
    slots: BTreeSet<u64>,
}

impl Window {
    fn new(start: u64, end: u64, anchor: u64) -> Self {
        Self {
            start,
            end,
            high: anchor,
            seen: BTreeSet::new(),
            slots: BTreeSet::new(),
        }
    }

    fn page(&mut self, rows: &[Value], limit: usize) -> Result<bool> {
        if rows.len() > limit || rows.is_empty() {
            return Err(invalid());
        }
        for row in rows {
            let slot = row["slot"].as_u64().ok_or_else(invalid)?;
            let id = signature(&row["signature"])?;
            if slot > self.high
                || !self.seen.insert(id.0)
                || row["confirmationStatus"] != "finalized"
            {
                return Err(invalid());
            }
            self.high = slot;
            match row.get("err") {
                Some(Value::Null) => {
                    if (self.start..self.end).contains(&slot) {
                        self.slots.insert(slot);
                    }
                }
                Some(Value::Object(_) | Value::String(_)) => {}
                _ => return Err(invalid()),
            }
            if slot < self.start {
                return Ok(true);
            }
        }
        // A short page alone might mean provider retention ended here.
        if rows.len() != limit {
            return Err(invalid());
        }
        Ok(false)
    }
}

/// Anchor above the interval, never inside its final slot. A signature need
/// not invoke Bubblegum to establish a transaction's ordering boundary.
pub async fn locate(
    rpc: &str,
    start: u64,
    end: u64,
    check: impl Fn() -> Result<()> + Sync,
) -> Result<(u64, BTreeSet<u64>)> {
    let source = Source::new(rpc)
        .map_err(Error::other)?
        .with_retries(8)
        .with_pacing_ms(150);
    locate_with(&source, start, end, check).await
}

/// Same as [`locate`] but reuses a persistent [`Source`] connection pool and AIMD state.
pub async fn locate_with(
    source: &Source,
    start: u64,
    mut end: u64,
    check: impl Fn() -> Result<()> + Sync,
) -> Result<(u64, BTreeSet<u64>)> {
    if end <= start || end - start > 16384 {
        return Err(invalid());
    }
    let call = async |method, params, limit| {
        source
            .call_checked::<Value>(method, params, limit, &check)
            .await
            .map_err(|e| Error::other(e.details().1))
    };
    loop {
        check()?;
        let slots = call(
            "getBlocksWithLimit",
            json!([end,16,{"commitment":"finalized"}]),
            2048,
        )
        .await?;
        let mut found = None;
        let mut previous = end - 1;
        for slot in slots
            .as_array()
            .filter(|s| s.len() <= 16)
            .ok_or_else(invalid)?
        {
            let anchor = slot
                .as_u64()
                .filter(|&s| s > previous && s - end <= 4096)
                .ok_or_else(invalid)?;
            check()?;
            let block = call(
                "getBlock",
                json!([anchor,{"transactionDetails":"signatures","rewards":false,
                        "maxSupportedTransactionVersion":0,"commitment":"finalized"}]),
                2 << 20,
            )
            .await?;
            if let Some(sig) = anchor_signature(&block)? {
                found = Some((anchor, sig));
                break;
            }
            previous = anchor;
        }
        let (anchor, mut before) =
            found.ok_or_else(|| Error::other("no signed block above candidate range"))?;
        let mut window = Window::new(start, end, anchor);
        window.seen.insert(before.0);
        for _ in 0..6 {
            check()?;
            let reply = call(
                "getSignaturesForAddress",
                json!([BUBBLEGUM,{"limit":1000,
              "commitment":"finalized","before":before.to_string(),"minContextSlot":anchor}]),
                2 << 20,
            )
            .await?;
            let rows = reply.as_array().ok_or_else(invalid)?;
            if window.page(rows, 1000)? {
                return Ok((end, window.slots));
            }
            before = signature(&rows.last().ok_or_else(invalid)?["signature"])?;
        }
        // A dense period can exceed the page budget. Re-anchor closer to the
        // checkpoint without discarding any unexamined part of the window.
        if end - start == 1 {
            return Err(invalid());
        }
        end = start + ((end - start) / 4).max(1);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn row(slot: u64, n: u8) -> Value {
        json!({"slot":slot,"signature":bs58::encode([n;64]).into_string(),"err":null,"confirmationStatus":"finalized"})
    }

    #[test]
    fn only_a_well_formed_empty_block_can_defer_the_anchor() {
        let signed = Signature([42; 64]);
        assert!(
            anchor_signature(&json!({"signatures":[]}))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            anchor_signature(&json!({"signatures":[signed]})).unwrap(),
            Some(signed)
        );
        for v in [
            Value::Null,
            json!({}),
            json!({"signatures":null}),
            json!({"signatures":["invalid"]}),
        ] {
            assert!(anchor_signature(&v).is_err());
        }
    }

    #[test]
    fn exact_boundaries_and_same_slot_pagination() {
        let mut p = Window::new(100, 105, 106);
        let mut failed = row(102, 3);
        failed["err"] = json!({"InstructionError":[1,"failed"]});
        assert!(!p.page(&[row(106, 0), row(105, 1), row(104, 2)], 3).unwrap());
        assert!(!p.page(&[row(104, 4), failed, row(100, 5)], 3).unwrap());
        assert!(p.page(&[row(99, 6)], 3).unwrap());
        assert_eq!(p.slots, BTreeSet::from([100, 104]));
    }

    #[test]
    fn missing_history_reordering_and_repeated_pages_fail() {
        for page in [
            vec![],
            vec![row(101, 1)],
            vec![row(106, 1), row(99, 3)],
            vec![row(101, 1), row(102, 2), row(99, 3)],
            vec![row(101, 1), row(101, 1), row(99, 3)],
        ] {
            assert!(Window::new(100, 105, 105).page(&page, 3).is_err());
        }
        let mut p = Window::new(100, 105, 105);
        assert!(!p.page(&[row(104, 1), row(103, 2)], 2).unwrap());
        assert!(p.page(&[row(103, 2), row(99, 3)], 2).is_err());
        for key in ["err", "signature", "slot", "confirmationStatus"] {
            let mut r = row(103, 1);
            r.as_object_mut().unwrap().remove(key);
            assert!(
                Window::new(100, 105, 105)
                    .page(&[r, row(99, 3)], 2)
                    .is_err()
            );
        }
    }
}
