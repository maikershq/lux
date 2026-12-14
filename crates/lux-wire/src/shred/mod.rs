//! Merkle Shred parser (Agave v3.0 and v4.0/Alpenglow compatible).

mod fec;

pub use fec::{FecSetAssembler, build_test_fec_set};

use crate::{
    WireError, WireResult,
    types::{Hash, Signature},
};

pub const SIZE_OF_SIGNATURE: usize = 64;
pub const SIZE_OF_COMMON_HEADER: usize = 19;
pub const SIZE_OF_DATA_HEADER: usize = 5;
pub const SIZE_OF_CODE_HEADER: usize = 6;
pub const SIZE_OF_DATA_HEADERS: usize =
    SIZE_OF_SIGNATURE + SIZE_OF_COMMON_HEADER + SIZE_OF_DATA_HEADER;
pub const SIZE_OF_CODE_HEADERS: usize =
    SIZE_OF_SIGNATURE + SIZE_OF_COMMON_HEADER + SIZE_OF_CODE_HEADER;
pub const SIZE_OF_DATA_PAYLOAD: usize = 1203;
pub const SIZE_OF_CODE_PAYLOAD: usize = 1228;
pub const SIZE_OF_MERKLE_PROOF_ENTRY: usize = 20;

pub const FLAG_DATA_COMPLETE_SHRED: u8 = 0b0100_0000;
pub const FLAG_LAST_SHRED_IN_SLOT: u8 = 0b1100_0000;

/// Merkle shred variant decoded from byte offset 64 (Agave v3.0 and v4.0 compatible).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShredVariant {
    MerkleCode {
        proof_size: u8,
        chained: bool,
        resigned: bool,
    },
    MerkleData {
        proof_size: u8,
        chained: bool,
        resigned: bool,
    },
}

impl ShredVariant {
    pub const MERKLE_DATA_TAG: u8 = 0x96;
    pub const MERKLE_CODE_TAG: u8 = 0x66;

    pub fn from_byte(byte: u8) -> WireResult<Self> {
        let proof_size = byte & 0x0f;
        match byte & 0xf0 {
            0x40 => Ok(Self::MerkleCode {
                proof_size,
                chained: false,
                resigned: false,
            }),
            0x60 => Ok(Self::MerkleCode {
                proof_size,
                chained: true,
                resigned: false,
            }),
            0x70 => Ok(Self::MerkleCode {
                proof_size,
                chained: true,
                resigned: true,
            }),
            0x80 => Ok(Self::MerkleData {
                proof_size,
                chained: false,
                resigned: false,
            }),
            0x90 => Ok(Self::MerkleData {
                proof_size,
                chained: true,
                resigned: false,
            }),
            0xb0 => Ok(Self::MerkleData {
                proof_size,
                chained: true,
                resigned: true,
            }),
            _ => Err(WireError::InvalidShred(format!(
                "unsupported shred variant byte: 0x{byte:02x}"
            ))),
        }
    }

    pub const fn payload_size(self) -> usize {
        match self {
            Self::MerkleData { .. } => SIZE_OF_DATA_PAYLOAD,
            Self::MerkleCode { .. } => SIZE_OF_CODE_PAYLOAD,
        }
    }

    pub const fn trailer_size(self) -> usize {
        let (proof_size, chained, resigned) = match self {
            Self::MerkleData {
                proof_size,
                chained,
                resigned,
            }
            | Self::MerkleCode {
                proof_size,
                chained,
                resigned,
            } => (proof_size, chained, resigned),
        };
        (if chained { 32 } else { 0 })
            + (proof_size as usize) * SIZE_OF_MERKLE_PROOF_ENTRY
            + (if resigned { 64 } else { 0 })
    }

    pub const fn end_of_body(self) -> usize {
        self.payload_size().saturating_sub(self.trailer_size())
    }

    pub const fn erasure_shard_len(self) -> usize {
        let start = match self {
            Self::MerkleData { .. } => SIZE_OF_SIGNATURE,
            Self::MerkleCode { .. } => SIZE_OF_CODE_HEADERS,
        };
        self.end_of_body().saturating_sub(start)
    }

    pub fn to_byte(self) -> u8 {
        match self {
            Self::MerkleCode {
                proof_size,
                chained: false,
                resigned: false,
            } => 0x40 | (proof_size & 0x0f),
            Self::MerkleCode {
                proof_size,
                chained: true,
                resigned: false,
            } => 0x60 | (proof_size & 0x0f),
            Self::MerkleCode {
                proof_size,
                chained: _,
                resigned: true,
            } => 0x70 | (proof_size & 0x0f),
            Self::MerkleData {
                proof_size,
                chained: false,
                resigned: false,
            } => 0x80 | (proof_size & 0x0f),
            Self::MerkleData {
                proof_size,
                chained: true,
                resigned: false,
            } => 0x90 | (proof_size & 0x0f),
            Self::MerkleData {
                proof_size,
                chained: _,
                resigned: true,
            } => 0xb0 | (proof_size & 0x0f),
        }
    }
}

/// Parsed Merkle Data shred.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataShred {
    pub signature: Signature,
    pub variant: ShredVariant,
    pub slot: u64,
    pub index: u32,
    pub version: u16,
    pub fec_set_index: u32,
    pub parent_offset: u16,
    pub flags: u8,
    pub payload: Vec<u8>,
    pub raw_erasure_shard: Vec<u8>,
    pub chained_merkle_root: Option<Hash>,
}

impl DataShred {
    pub const fn data_complete(&self) -> bool {
        self.flags & FLAG_DATA_COMPLETE_SHRED == FLAG_DATA_COMPLETE_SHRED
    }

    pub const fn last_in_slot(&self) -> bool {
        self.flags & FLAG_LAST_SHRED_IN_SLOT == FLAG_LAST_SHRED_IN_SLOT
    }
}

/// Parsed Merkle Coding shred.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeShred {
    pub signature: Signature,
    pub variant: ShredVariant,
    pub slot: u64,
    pub index: u32,
    pub version: u16,
    pub fec_set_index: u32,
    pub num_data_shreds: u16,
    pub num_code_shreds: u16,
    pub position: u16,
    pub raw_erasure_shard: Vec<u8>,
    pub chained_merkle_root: Option<Hash>,
}

/// Parsed Merkle shred (Data or Code).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParsedShred {
    Data(DataShred),
    Code(CodeShred),
}

impl ParsedShred {
    pub fn parse(raw: &[u8]) -> WireResult<Self> {
        if raw.len() < SIZE_OF_CODE_HEADERS {
            return Err(WireError::UnexpectedEof);
        }
        let variant = ShredVariant::from_byte(raw[64])?;
        let required_len = variant.payload_size();
        if raw.len() < required_len {
            return Err(WireError::InvalidLength {
                expected: required_len,
                actual: raw.len(),
            });
        }
        let shred = &raw[..required_len];
        let signature = Signature::from_slice(&shred[0..64])?;
        let slot = u64::from_le_bytes(shred[65..73].try_into().expect("8 bytes"));
        let index = u32::from_le_bytes(shred[73..77].try_into().expect("4 bytes"));
        let version = u16::from_le_bytes(shred[77..79].try_into().expect("2 bytes"));
        let fec_set_index = u32::from_le_bytes(shred[79..83].try_into().expect("4 bytes"));
        let end_of_body = variant.end_of_body();
        let chained = matches!(
            variant,
            ShredVariant::MerkleData { chained: true, .. }
                | ShredVariant::MerkleCode { chained: true, .. }
        );
        let chained_merkle_root = if chained && end_of_body + 32 <= shred.len() {
            Some(Hash::from_slice(&shred[end_of_body..end_of_body + 32])?)
        } else {
            None
        };

        match variant {
            ShredVariant::MerkleData { .. } => {
                let parent_offset = u16::from_le_bytes(shred[83..85].try_into().expect("2 bytes"));
                let flags = shred[85];
                let size = usize::from(u16::from_le_bytes(
                    shred[86..88].try_into().expect("2 bytes"),
                ));
                if size < SIZE_OF_DATA_HEADERS || size > end_of_body {
                    return Err(WireError::InvalidShred(format!(
                        "data shred size {size} out of bounds [{SIZE_OF_DATA_HEADERS}..={end_of_body}]"
                    )));
                }
                Ok(Self::Data(DataShred {
                    signature,
                    variant,
                    slot,
                    index,
                    version,
                    fec_set_index,
                    parent_offset,
                    flags,
                    payload: shred[SIZE_OF_DATA_HEADERS..size].to_vec(),
                    raw_erasure_shard: shred[SIZE_OF_SIGNATURE..end_of_body].to_vec(),
                    chained_merkle_root,
                }))
            }
            ShredVariant::MerkleCode { .. } => {
                let num_data_shreds =
                    u16::from_le_bytes(shred[83..85].try_into().expect("2 bytes"));
                let num_code_shreds =
                    u16::from_le_bytes(shred[85..87].try_into().expect("2 bytes"));
                let position = u16::from_le_bytes(shred[87..89].try_into().expect("2 bytes"));
                if num_data_shreds == 0 || num_code_shreds == 0 || position >= num_code_shreds {
                    return Err(WireError::InvalidShred(
                        "invalid coding shred erasure config".into(),
                    ));
                }
                Ok(Self::Code(CodeShred {
                    signature,
                    variant,
                    slot,
                    index,
                    version,
                    fec_set_index,
                    num_data_shreds,
                    num_code_shreds,
                    position,
                    raw_erasure_shard: shred[SIZE_OF_CODE_HEADERS..end_of_body].to_vec(),
                    chained_merkle_root,
                }))
            }
        }
    }
}
