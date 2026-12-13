//! Solana Entry and VersionedTransaction binary codecs plus lightweight SystemProgram transfer builder.

use crate::{
    WireResult,
    codec::{WireReader, WireWriter},
    types::{Hash, Keypair, Pubkey, SYSTEM_PROGRAM_ID, Signature},
};

/// Compiled instruction inside a Solana message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledInstruction {
    pub program_id_index: u8,
    pub accounts: Vec<u8>,
    pub data: Vec<u8>,
}

/// Versioned v0 Address Lookup Table reference.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageAddressTableLookup {
    pub account_key: Pubkey,
    pub writable_indexes: Vec<u8>,
    pub readonly_indexes: Vec<u8>,
}

/// Decoded Solana transaction (Legacy or Versioned v0) with raw serialized bytes preserved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawTransaction {
    pub version: Option<u8>,
    pub signatures: Vec<Signature>,
    pub num_required_signatures: u8,
    pub num_readonly_signed: u8,
    pub num_readonly_unsigned: u8,
    pub static_account_keys: Vec<Pubkey>,
    pub recent_blockhash: Hash,
    pub instructions: Vec<CompiledInstruction>,
    pub address_table_lookups: Vec<MessageAddressTableLookup>,
    pub raw_bytes: Vec<u8>,
}

/// Solana PoH ledger Entry decoded from reassembled shreds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub num_hashes: u64,
    pub hash: Hash,
    pub transactions: Vec<RawTransaction>,
}

impl Entry {
    /// Encodes a `Vec<Entry>` in Agave bincode wire format (for tests and synthetic shred fixtures).
    pub fn encode_vec(entries: &[Entry]) -> Vec<u8> {
        let mut w = WireWriter::new();
        w.write_u64(entries.len() as u64);
        for entry in entries {
            w.write_u64(entry.num_hashes);
            w.write_hash(&entry.hash);
            w.write_u64(entry.transactions.len() as u64);
            for tx in &entry.transactions {
                w.write_bytes(&tx.raw_bytes);
            }
        }
        w.into_bytes()
    }
}

/// Decodes one `VersionedTransaction` (legacy or v0) from a standalone byte slice.
pub fn decode_versioned_tx(bytes: &[u8]) -> WireResult<RawTransaction> {
    let mut r = WireReader::new(bytes);
    read_versioned_tx(&mut r)
}

/// Reads one `VersionedTransaction` (Legacy, v0, or SIMD-0385 v1) from a `WireReader`.
pub fn read_versioned_tx(r: &mut WireReader<'_>) -> WireResult<RawTransaction> {
    let start = r.position();
    let discriminator = r.read_u8()?;
    if discriminator == 0x81 {
        return read_v1_tx(r, start);
    }
    if discriminator & 0x80 != 0 {
        return Err(crate::WireError::InvalidDiscriminant(u32::from(
            discriminator,
        )));
    }
    let num_sigs = usize::from(discriminator);
    let mut signatures = Vec::with_capacity(num_sigs);
    for _ in 0..num_sigs {
        signatures.push(r.read_signature()?);
    }

    let first_byte = r.read_u8()?;
    let (version, num_required_signatures) = if first_byte & 0x80 != 0 {
        let v = first_byte & 0x7f;
        let num_req = r.read_u8()?;
        (Some(v), num_req)
    } else {
        (None, first_byte)
    };
    let num_readonly_signed = r.read_u8()?;
    let num_readonly_unsigned = r.read_u8()?;

    let num_keys = usize::from(r.read_short_u16()?);
    let mut static_account_keys = Vec::with_capacity(num_keys);
    for _ in 0..num_keys {
        static_account_keys.push(r.read_pubkey()?);
    }

    let recent_blockhash = r.read_hash()?;

    let num_ixs = usize::from(r.read_short_u16()?);
    let mut instructions = Vec::with_capacity(num_ixs);
    for _ in 0..num_ixs {
        let program_id_index = r.read_u8()?;
        let acc_len = usize::from(r.read_short_u16()?);
        let accounts = r.read_bytes(acc_len)?.to_vec();
        let data_len = usize::from(r.read_short_u16()?);
        let data = r.read_bytes(data_len)?.to_vec();
        instructions.push(CompiledInstruction {
            program_id_index,
            accounts,
            data,
        });
    }

    let mut address_table_lookups = Vec::new();
    if version.is_some() {
        let num_alts = usize::from(r.read_short_u16()?);
        address_table_lookups.reserve(num_alts);
        for _ in 0..num_alts {
            let account_key = r.read_pubkey()?;
            let w_len = usize::from(r.read_short_u16()?);
            let writable_indexes = r.read_bytes(w_len)?.to_vec();
            let r_len = usize::from(r.read_short_u16()?);
            let readonly_indexes = r.read_bytes(r_len)?.to_vec();
            address_table_lookups.push(MessageAddressTableLookup {
                account_key,
                writable_indexes,
                readonly_indexes,
            });
        }
    }

    let end = r.position();
    Ok(RawTransaction {
        version,
        signatures,
        num_required_signatures,
        num_readonly_signed,
        num_readonly_unsigned,
        static_account_keys,
        recent_blockhash,
        instructions,
        address_table_lookups,
        raw_bytes: r.slice(start, end).to_vec(),
    })
}

/// Reads a SIMD-0385 Transaction V1 (version byte `0x81` already consumed, tail signatures).
fn read_v1_tx(r: &mut WireReader<'_>, start: usize) -> WireResult<RawTransaction> {
    let num_required_signatures = r.read_u8()?;
    let num_readonly_signed = r.read_u8()?;
    let num_readonly_unsigned = r.read_u8()?;
    let config_mask = r.read_u32()?;
    let recent_blockhash = r.read_hash()?;
    let num_ixs = usize::from(r.read_u8()?);
    let num_keys = usize::from(r.read_u8()?);

    let mut static_account_keys = Vec::with_capacity(num_keys);
    for _ in 0..num_keys {
        static_account_keys.push(r.read_pubkey()?);
    }

    // Each set bit in TransactionConfigMask corresponds to 4 bytes in ConfigValues.
    let config_bytes = (config_mask.count_ones() as usize) * 4;
    let _ = r.read_bytes(config_bytes)?;

    let mut ix_headers = Vec::with_capacity(num_ixs);
    for _ in 0..num_ixs {
        let program_id_index = r.read_u8()?;
        let acc_len = usize::from(r.read_u8()?);
        let data_len = usize::from(r.read_u16()?);
        ix_headers.push((program_id_index, acc_len, data_len));
    }

    let mut instructions = Vec::with_capacity(num_ixs);
    for (program_id_index, acc_len, data_len) in ix_headers {
        let accounts = r.read_bytes(acc_len)?.to_vec();
        let data = r.read_bytes(data_len)?.to_vec();
        instructions.push(CompiledInstruction {
            program_id_index,
            accounts,
            data,
        });
    }

    let mut signatures = Vec::with_capacity(usize::from(num_required_signatures));
    for _ in 0..num_required_signatures {
        signatures.push(r.read_signature()?);
    }

    let end = r.position();
    Ok(RawTransaction {
        version: Some(1),
        signatures,
        num_required_signatures,
        num_readonly_signed,
        num_readonly_unsigned,
        static_account_keys,
        recent_blockhash,
        instructions,
        address_table_lookups: Vec::new(),
        raw_bytes: r.slice(start, end).to_vec(),
    })
}

/// Decodes a `DATA_COMPLETE` `BlockComponent` payload, returning its `Entry` list
/// (or an empty `Vec` if the segment is an Alpenglow `BlockMarker`).
pub fn decode_entries(payload: &[u8]) -> WireResult<Vec<Entry>> {
    match crate::block_component::decode_block_component(payload)? {
        crate::block_component::BlockComponent::EntryBatch(entries) => Ok(entries),
        crate::block_component::BlockComponent::Marker(_) => Ok(Vec::new()),
    }
}

/// Builds and signs a canonical Solana legacy `SystemProgram::Transfer` transaction.
pub fn build_system_transfer(
    payer: &Keypair,
    recipient: &Pubkey,
    lamports: u64,
    recent_blockhash: Hash,
) -> Vec<u8> {
    let payer_pk = payer.pubkey();
    let same_account = payer_pk == *recipient;

    // Build message bytes first (signed by Ed25519).
    let mut msg = WireWriter::with_capacity(160);
    msg.write_u8(1); // num_required_signatures
    msg.write_u8(0); // num_readonly_signed_accounts
    msg.write_u8(1); // num_readonly_unsigned_accounts (SystemProgram)

    if same_account {
        msg.write_short_u16(2);
        msg.write_pubkey(&payer_pk);
        msg.write_pubkey(&SYSTEM_PROGRAM_ID);
    } else {
        msg.write_short_u16(3);
        msg.write_pubkey(&payer_pk);
        msg.write_pubkey(recipient);
        msg.write_pubkey(&SYSTEM_PROGRAM_ID);
    }

    msg.write_hash(&recent_blockhash);

    // 1 instruction: SystemProgram::Transfer (discriminant = 2u32 LE, lamports = u64 LE).
    msg.write_short_u16(1);
    let program_idx = if same_account { 1 } else { 2 };
    let to_idx = if same_account { 0 } else { 1 };
    msg.write_u8(program_idx);
    msg.write_short_u16(2);
    msg.write_u8(0);
    msg.write_u8(to_idx);
    msg.write_short_u16(12);
    msg.write_u32(2); // SystemInstruction::Transfer
    msg.write_u64(lamports);

    let msg_bytes = msg.into_bytes();
    let sig = payer.sign(&msg_bytes);

    let mut tx = WireWriter::with_capacity(1 + 64 + msg_bytes.len());
    tx.write_short_u16(1);
    tx.write_signature(&sig);
    tx.write_bytes(&msg_bytes);
    tx.into_bytes()
}
