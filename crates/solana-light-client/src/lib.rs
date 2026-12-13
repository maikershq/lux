//! Unified super-light Solana client combining P2P Gossip/Repair, read-optimized data plane, and direct leader TPU QUIC writes.

pub mod client;
pub mod config;
mod pool;

pub use client::{HealthSnapshot, SolanaLightClient};
pub use config::{ClusterPreset, LightClientConfig};
pub use solana_light_p2p::{repair::ReassembledBlock, table::PeerSummary};
pub use solana_light_read::{
    AccountData, Commitment, DataSlice, ReadError, ReadOptions, cache::ReadMetricsSnapshot,
    engine::VatActiveSetRankMap, router::EndpointSnapshot,
};
pub use solana_light_tpu::{schedule::LeaderTarget, writer::SendReport};
pub use solana_light_wire::{
    bls::{CertVerificationReport, FinalizationKind},
    tx::TxV1Config,
    types::{Hash, Keypair, Pubkey, Signature},
};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("p2p error: {0}")]
    P2p(#[from] solana_light_p2p::P2pError),
    #[error("read error: {0}")]
    Read(#[from] solana_light_read::ReadError),
    #[error("tpu error: {0}")]
    Tpu(#[from] solana_light_tpu::TpuError),
    #[error("wire error: {0}")]
    Wire(#[from] solana_light_wire::WireError),
    #[error("invalid config: {0}")]
    Config(String),
}

pub type ClientResult<T> = Result<T, ClientError>;
