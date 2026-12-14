//! Solana Entry and VersionedTransaction binary codecs plus lightweight SystemProgram transfer builder.

use crate::{
    WireResult,
    codec::{WireReader, WireWriter},
    types::{Hash, Keypair, PACKET_DATA_SIZE, Pubkey, SYSTEM_PROGRAM_ID, Signature},
};

/// Maximum serialized size of a `SIMD-0296` / `SIMD-0385` / `SIMD-0742` Transaction V1 (`0x81`).
pub const MAX_TX_SIZE_V1: usize = 8_192;

/// Returns the protocol max wire byte size for `raw_tx_bytes` (`8192` for v1 `0x81`, `1232` for legacy/v0).
pub fn max_tx_wire_size(raw_tx_bytes: &[u8]) -> usize {
    if raw_tx_bytes.first() == Some(&0x81) {
        MAX_TX_SIZE_V1
    } else {
        PACKET_DATA_SIZE
    }
}

/// Zero-allocation extraction of the primary fee-payer signature from a Legacy, v0, or `SIMD-0385` v1 tx.
pub fn extract_first_signature(bytes: &[u8]) -> WireResult<Signature> {
    let mut r = WireReader::new(bytes);
    let first = r.read_u8()?;
    if first == 0x81 {
        let num_sigs = usize::from(r.read_u8()?);
        if num_sigs == 0 {
            return Err(crate::WireError::InvalidSignature);
        }
        let _ro_signed = r.read_u8()?;
        let _ro_unsigned = r.read_u8()?;
        let config_mask = r.read_u32()?;
        let _blockhash = r.read_bytes(32)?;
        let num_ixs = usize::from(r.read_u8()?);
        let num_keys = usize::from(r.read_u8()?);
        let _ = r.read_bytes(num_keys * 32)?;
        let _ = r.read_bytes((config_mask.count_ones() as usize) * 4)?;
        let mut payload_len = 0usize;
        for _ in 0..num_ixs {
            let _prog = r.read_u8()?;
            let acc_len = usize::from(r.read_u8()?);
            let data_len = usize::from(r.read_u16()?);
            payload_len = payload_len.saturating_add(acc_len).saturating_add(data_len);
        }
        let _ = r.read_bytes(payload_len)?;
        let sig = r.read_signature()?;
        let _ = r.read_bytes((num_sigs - 1) * 64)?;
        return Ok(sig);
    }
    if first & 0x80 != 0 {
        return Err(crate::WireError::InvalidDiscriminant(u32::from(first)));
    }
    if first == 0 {
        return Err(crate::WireError::InvalidSignature);
    }
    r.read_signature()
}

/// Native resource/fee header options for `SIMD-0385` Transaction V1 (`TransactionConfigMask`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxV1Config {
    /// Total priority fee in lamports (bits `[0, 1]`, 8-byte LE `u64`).
    pub priority_fee_lamports: Option<u64>,
    /// Compute unit limit (bit `[2]`, 4-byte LE `u32`). Defaults to `1_000` in `build_v1_system_transfer`
    /// because SIMD-0385 assigns `0` CUs when bit 2 is unset.
    pub compute_unit_limit: Option<u32>,
    /// Requested loaded accounts data size limit in bytes (bit `[3]`, 4-byte LE `u32`).
    pub loaded_accounts_data_size_limit: Option<u32>,
    /// Requested heap size in bytes, 32 KiB..=256 KiB multiple of 1 KiB (bit `[4]`, 4-byte LE `u32`).
    pub heap_size: Option<u32>,
}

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

/// Builds and signs an Agave v4.5 / `SIMD-0385` Transaction V1 (`0x81`) native SOL transfer
/// with inline `TransactionConfigMask` (priority fee / compute unit limit) and tail Ed25519 signature.
pub fn build_v1_system_transfer(
    payer: &Keypair,
    recipient: &Pubkey,
    lamports: u64,
    recent_blockhash: Hash,
    config: TxV1Config,
) -> Vec<u8> {
    let payer_pk = payer.pubkey();
    let same_account = payer_pk == *recipient;
    // SIMD-0385: unset bit 2 defaults CU limit to 0, so always set a safe CU limit for transfers.
    let cu_limit = config.compute_unit_limit.unwrap_or(1_000);

    let mut mask: u32 = 0b00100; // bit 2: compute_unit_limit
    if config.priority_fee_lamports.is_some() {
        mask |= 0b00011; // bits [0, 1]: priority_fee (both bits required)
    }
    if config.loaded_accounts_data_size_limit.is_some() {
        mask |= 0b01000; // bit 3
    }
    if config.heap_size.is_some() {
        mask |= 0b10000; // bit 4
    }

    let mut msg = WireWriter::with_capacity(224);
    msg.write_u8(0x81); // VersionByte = 129 (SIMD-0385 Transaction V1)
    msg.write_u8(1); // num_required_signatures
    msg.write_u8(0); // num_readonly_signed_accounts
    msg.write_u8(1); // num_readonly_unsigned_accounts (SystemProgram)
    msg.write_u32(mask);
    msg.write_hash(&recent_blockhash);
    msg.write_u8(1); // num_instructions

    if same_account {
        msg.write_u8(2); // num_addresses
        msg.write_pubkey(&payer_pk);
        msg.write_pubkey(&SYSTEM_PROGRAM_ID);
    } else {
        msg.write_u8(3); // num_addresses
        msg.write_pubkey(&payer_pk);
        msg.write_pubkey(recipient);
        msg.write_pubkey(&SYSTEM_PROGRAM_ID);
    }

    // ConfigValues in ascending bit order matching TransactionConfigMask.
    if let Some(fee) = config.priority_fee_lamports {
        msg.write_u64(fee);
    }
    msg.write_u32(cu_limit);
    if let Some(loaded_limit) = config.loaded_accounts_data_size_limit {
        msg.write_u32(loaded_limit);
    }
    if let Some(heap) = config.heap_size {
        msg.write_u32(heap);
    }

    // InstructionHeader: (program_id_index: u8, num_accounts: u8, data_len: u16 LE).
    let program_idx = if same_account { 1 } else { 2 };
    let to_idx = if same_account { 0 } else { 1 };
    msg.write_u8(program_idx);
    msg.write_u8(2);
    msg.write_u16(12);

    // InstructionPayload: account indices followed by instruction data.
    msg.write_u8(0);
    msg.write_u8(to_idx);
    msg.write_u32(2); // SystemInstruction::Transfer
    msg.write_u64(lamports);

    let msg_bytes = msg.into_bytes();
    let sig = payer.sign(&msg_bytes);

    let mut tx = Vec::with_capacity(msg_bytes.len() + 64);
    tx.extend_from_slice(&msg_bytes);
    tx.extend_from_slice(sig.as_bytes());
    tx
}
