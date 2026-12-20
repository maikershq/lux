//! Mirrored archive cursor and census summary persisted on fast local storage
//! so busy-disk runs never need to open the archive SQLite file.
use std::io::{Error, Result};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MirrorState {
    pub from: u64,
    pub next: u64,
    pub floor: u64,
    pub blocks: u64,
    pub bytes: u64,
    pub transactions: u64,
    pub events: u64,
    pub staged: u64,
    pub seed_blocks: u64,
    pub seed_bytes: u64,
    pub prefix_verified_trees: Option<u64>,
    pub selecting: bool,
    pub selected_next: Option<u64>,
    pub selected_blocks: u64,
    pub selected_bytes: u64,
    pub selected_transactions: u64,
    pub selected_events: u64,
    pub tip: Option<String>,
    pub bulk_pending: bool,
    pub catalog: Value,
}

impl MirrorState {
    pub fn from_status(status: &Value, selecting: bool, tip: Option<String>) -> Result<Self> {
        let slots = &status["catalog"]["slots"];
        let s0 = slots[0].as_u64().ok_or_else(|| Error::other("bad slots"))?;
        let s1 = slots[1].as_u64().ok_or_else(|| Error::other("bad slots"))?;
        let sel = &status["selected"];
        Ok(Self {
            from: status["from"].as_u64().unwrap_or(0),
            next: status["next"].as_u64().unwrap_or(0),
            floor: s0.min(s1),
            blocks: status["blocks"].as_u64().unwrap_or(0),
            bytes: status["bytes"].as_u64().unwrap_or(0),
            transactions: status["transactions"].as_u64().unwrap_or(0),
            events: status["events"].as_u64().unwrap_or(0),
            staged: status["staged"].as_u64().unwrap_or(0),
            seed_blocks: status["seedBlocks"].as_u64().unwrap_or(0),
            seed_bytes: status["seedBytes"].as_u64().unwrap_or(0),
            prefix_verified_trees: status["prefixVerifiedTrees"].as_u64(),
            selecting,
            selected_next: sel["next"].as_u64(),
            selected_blocks: sel["blocks"].as_u64().unwrap_or(0),
            selected_bytes: sel["bytes"].as_u64().unwrap_or(0),
            selected_transactions: sel["transactions"].as_u64().unwrap_or(0),
            selected_events: sel["events"].as_u64().unwrap_or(0),
            tip,
            bulk_pending: status["bulkPending"].as_bool().unwrap_or(false),
            catalog: status["catalog"].clone(),
        })
    }

    pub fn active_next(&self) -> u64 {
        if self.selecting {
            self.selected_next.unwrap_or(self.next)
        } else {
            self.next
        }
    }

    pub fn advance(&mut self, end: u64, blocks: u64, bytes: u64, txs: u64, tip: Option<String>) {
        if self.selecting {
            self.selected_next = Some(end);
            self.selected_blocks += blocks;
            self.selected_bytes += bytes;
            self.selected_transactions += txs;
            self.tip = tip;
        } else {
            self.next = end;
            self.blocks += blocks;
            self.bytes += bytes;
            self.transactions += txs;
        }
    }

    pub fn to_status(&self, spool_bytes: u64, spool_batches: u64) -> Value {
        let selected = self.selected_next.map(|next| {
            serde_json::json!({
                "next": next,
                "blocks": self.selected_blocks,
                "bytes": self.selected_bytes,
                "transactions": self.selected_transactions,
                "events": self.selected_events,
            })
        });
        serde_json::json!({
            "selected": selected,
            "from": self.from,
            "next": self.next,
            "blocks": self.blocks,
            "bytes": self.bytes,
            "transactions": self.transactions,
            "events": self.events,
            "staged": self.staged,
            "seedBlocks": self.seed_blocks,
            "seedBytes": self.seed_bytes,
            "prefixVerifiedTrees": self.prefix_verified_trees,
            "bulkPending": self.bulk_pending,
            "spoolBytes": spool_bytes,
            "spoolBatches": spool_batches,
            "catalog": self.catalog,
        })
    }
}
