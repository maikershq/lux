//! Solana Entry and VersionedTransaction binary codecs plus lightweight SystemProgram transfer builder.

use crate::{
    WireError, WireResult,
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

/// Reads one `VersionedTransaction` from a `WireReader`, advancing past its exact byte span.
pub fn read_versioned_tx(r: &mut WireReader<'_>) -> WireResult<RawTransaction> {
    let start = r.position();
    let num_sigs = usize::from(r.read_short_u16()?);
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
    let raw_bytes = r.remaining_slice();
    let _ = raw_bytes;
    // Slice raw_bytes directly via full span helper.
    let _ = (start, end);

    let mut writer = WireWriter::with_capacity(end - start);
    write_raw_tx_fields(
        &mut writer,
        version,
        &signatures,
        num_required_signatures,
        num_readonly_signed,
        num_readonly_unsigned,
        &static_account_keys,
        &recent_blockhash,
        &instructions,
        &address_table_lookups,
    );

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
        raw_bytes: writer.into_bytes(),
    })
}

#[allow(clippy::too_many_arguments)]
fn write_raw_tx_fields(
    w: &mut WireWriter,
    version: Option<u8>,
    signatures: &[Signature],
    num_required_signatures: u8,
    num_readonly_signed: u8,
    num_readonly_unsigned: u8,
    static_account_keys: &[Pubkey],
    recent_blockhash: &Hash,
    instructions: &[CompiledInstruction],
    address_table_lookups: &[MessageAddressTableLookup],
) {
    w.write_short_u16(signatures.len() as u16);
    for sig in signatures {
        w.write_signature(sig);
    }
    if let Some(v) = version {
        w.write_u8(0x80 | v);
    }
    w.write_u8(num_required_signatures);
    w.write_u8(num_readonly_signed);
    w.write_u8(num_readonly_unsigned);
    w.write_short_u16(static_account_keys.len() as u16);
    for key in static_account_keys {
        w.write_pubkey(key);
    }
    w.write_hash(recent_blockhash);
    w.write_short_u16(instructions.len() as u16);
    for ix in instructions {
        w.write_u8(ix.program_id_index);
        w.write_short_u16(ix.accounts.len() as u16);
        w.write_bytes(&ix.accounts);
        w.write_short_u16(ix.data.len() as u16);
        w.write_bytes(&ix.data);
    }
    if version.is_some() {
        w.write_short_u16(address_table_lookups.len() as u16);
        for alt in address_table_lookups {
            w.write_pubkey(&alt.account_key);
            w.write_short_u16(alt.writable_indexes.len() as u16);
            w.write_bytes(&alt.writable_indexes);
            w.write_short_u16(alt.readonly_indexes.len() as u16);
            w.write_bytes(&alt.readonly_indexes);
        }
    }
}

/// Decodes one or more consecutive bincode-serialized `Vec<Entry>` frames from reassembled shred payloads.
pub fn decode_entries(payload: &[u8]) -> WireResult<Vec<Entry>> {
    let mut r = WireReader::new(payload);
    let mut all = Vec::new();
    while r.remaining() >= 8 {
        let count = r.read_vec_len(100_000)?;
        if count == 0 {
            continue;
        }
        for _ in 0..count {
            let num_hashes = r.read_u64()?;
            let hash = r.read_hash()?;
            let tx_count = r.read_vec_len(50_000)?;
            let mut transactions = Vec::with_capacity(tx_count);
            for _ in 0..tx_count {
                transactions.push(read_versioned_tx(&mut r)?);
            }
            all.push(Entry {
                num_hashes,
                hash,
                transactions,
            });
        }
    }
    if all.is_empty() && !payload.is_empty() {
        return Err(WireError::InvalidShred("no entries decoded".into()));
    }
    Ok(all)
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
