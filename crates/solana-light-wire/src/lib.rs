//! Zero-bloat Solana wire codecs and cryptographic primitives.

pub mod block_component;
pub mod bls;
pub mod codec;
pub mod gossip;
pub mod repair;
pub mod shred;
pub mod tls;
pub mod tx;
pub mod types;

use thiserror::Error;

/// Wire decoding and encoding errors.
#[derive(Debug, Error)]
pub enum WireError {
    #[error("unexpected end of input")]
    UnexpectedEof,
    #[error("invalid varint encoding")]
    InvalidVarint,
    #[error("invalid enum discriminant: {0}")]
    InvalidDiscriminant(u32),
    #[error("invalid base58: {0}")]
    InvalidBase58(String),
    #[error("invalid length: expected {expected}, got {actual}")]
    InvalidLength { expected: usize, actual: usize },
    #[error("invalid signature")]
    InvalidSignature,
    #[error("invalid shred: {0}")]
    InvalidShred(String),
    #[error("fec recovery failed: {0}")]
    FecError(String),
    #[error("packet exceeds max size: {0}")]
    PacketTooLarge(usize),
}

pub type WireResult<T> = Result<T, WireError>;
