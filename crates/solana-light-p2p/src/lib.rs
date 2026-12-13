//! Native UDP Gossip spy and ServeRepair Merkle shred client for Solana.

pub mod gossip;
pub mod repair;
pub mod table;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum P2pError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("wire error: {0}")]
    Wire(#[from] solana_light_wire::WireError),
    #[error("timed out waiting for {0}")]
    Timeout(String),
    #[error("no peers available for {0}")]
    NoPeers(String),
}

pub type P2pResult<T> = Result<T, P2pError>;
