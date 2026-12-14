//! Read-optimized Solana data plane.

pub mod cache;
pub mod coalescer;
pub mod discovery;
mod endpoint;
pub mod engine;
pub mod router;
pub mod rpc_meta;
pub mod sieve;
pub mod ws;

use lux_wire::types::Pubkey;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ReadError {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("rpc error {code}: {message}")]
    Rpc { code: i64, message: String },
    #[error("rate limited: {message}")]
    RateLimited {
        retry_after_ms: Option<u64>,
        message: String,
    },
    #[error("no healthy rpc endpoints available")]
    NoHealthyEndpoints,
    #[error("insufficient healthy endpoints for quorum: need {required}, available {available}")]
    InsufficientQuorumPeers { required: usize, available: usize },
    #[error("quorum mismatch across {respondents} endpoints (need {required} agreeing)")]
    QuorumMismatch { required: usize, respondents: usize },
    #[error("decode error: {0}")]
    Decode(String),
    #[error("channel closed")]
    Closed,
}

pub type ReadResult<T> = Result<T, ReadError>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Commitment {
    Processed,
    #[default]
    Confirmed,
    Finalized,
}

impl Commitment {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Processed => "processed",
            Self::Confirmed => "confirmed",
            Self::Finalized => "finalized",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DataSlice {
    pub offset: usize,
    pub length: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountData {
    pub lamports: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub rent_epoch: u64,
    pub space: u64,
    pub data: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ReadOptions {
    pub commitment: Commitment,
    pub data_slice: Option<DataSlice>,
    pub min_context_slot: Option<u64>,
    pub bypass_cache: bool,
}
