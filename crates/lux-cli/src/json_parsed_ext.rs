//! Local zero-RPC `jsonParsed` decoders for System Nonce and AddressLookupTable accounts.

use lux_client::{AccountData, Pubkey};
use serde_json::{Value, json};

use crate::json_parsed::SYSTEM_PROGRAM_ID;

pub const ADDRESS_LOOKUP_TABLE_PROGRAM_ID: &str = "AddressLookupTab1e1111111111111111111111111";

const NONCE_ACCOUNT_LEN: usize = 80;
const ALT_META_LEN: usize = 56;

fn read_u32_le(data: &[u8], off: usize) -> Option<u32> {
    Some(u32::from_le_bytes(data.get(off..off + 4)?.try_into().ok()?))
}

fn read_u64_le(data: &[u8], off: usize) -> Option<u64> {
    Some(u64::from_le_bytes(data.get(off..off + 8)?.try_into().ok()?))
}

fn read_pubkey(data: &[u8], off: usize) -> Option<Pubkey> {
    let bytes: [u8; 32] = data.get(off..off + 32)?.try_into().ok()?;
    Some(Pubkey::new(bytes))
}

/// Decodes an 80-byte System Program durable Nonce account into Solana `jsonParsed` format.
pub fn decode_system_nonce(acc: &AccountData) -> Option<Value> {
    if acc.owner.to_string() != SYSTEM_PROGRAM_ID || acc.data.len() != NONCE_ACCOUNT_LEN {
        return None;
    }
    let d = &acc.data;
    let version = read_u32_le(d, 0)?;
    let state = read_u32_le(d, 4)?;
    if version > 1 {
        return None;
    }
    match state {
        0 => Some(json!({
            "parsed": { "type": "uninitialized" },
            "program": "nonce",
            "space": acc.space,
        })),
        1 => {
            let authority = read_pubkey(d, 8)?;
            let blockhash = read_pubkey(d, 40)?;
            let lamports_per_signature = read_u64_le(d, 72)?;
            Some(json!({
                "parsed": {
                    "info": {
                        "authority": authority.to_string(),
                        "blockhash": blockhash.to_string(),
                        "feeCalculator": {
                            "lamportsPerSignature": lamports_per_signature.to_string(),
                        },
                    },
                    "type": "initialized",
                },
                "program": "nonce",
                "space": acc.space,
            }))
        }
        _ => None,
    }
}

/// Decodes a Solana AddressLookupTable (`ALT`) account into Solana `jsonParsed` format.
pub fn decode_address_lookup_table(acc: &AccountData) -> Option<Value> {
    if acc.owner.to_string() != ADDRESS_LOOKUP_TABLE_PROGRAM_ID {
        return None;
    }
    let d = &acc.data;
    if d.len() < ALT_META_LEN || !(d.len() - ALT_META_LEN).is_multiple_of(32) {
        return None;
    }
    if read_u32_le(d, 0)? != 1 {
        return None;
    }
    let deactivation_slot = read_u64_le(d, 4)?;
    let last_extended_slot = read_u64_le(d, 12)?;
    let last_extended_slot_start_index = *d.get(20)?;
    let authority = match *d.get(21)? {
        0 => None,
        1 => Some(read_pubkey(d, 22)?),
        _ => return None,
    };

    let count = (d.len() - ALT_META_LEN) / 32;
    let mut addresses = Vec::with_capacity(count);
    for i in 0..count {
        addresses.push(read_pubkey(d, ALT_META_LEN + i * 32)?.to_string());
    }

    let mut info = serde_json::Map::new();
    info.insert("addresses".into(), json!(addresses));
    if let Some(auth) = authority {
        info.insert("authority".into(), json!(auth.to_string()));
    }
    info.insert(
        "deactivationSlot".into(),
        json!(deactivation_slot.to_string()),
    );
    info.insert(
        "lastExtendedSlot".into(),
        json!(last_extended_slot.to_string()),
    );
    info.insert(
        "lastExtendedSlotStartIndex".into(),
        json!(last_extended_slot_start_index),
    );

    Some(json!({
        "parsed": {
            "info": Value::Object(info),
            "type": "lookupTable",
        },
        "program": "address-lookup-table",
        "space": acc.space,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_initialized_system_nonce_locally() {
        let sys: Pubkey = SYSTEM_PROGRAM_ID.parse().unwrap();
        let auth = Pubkey::new([0x11; 32]);
        let bh = Pubkey::new([0x22; 32]);
        let mut data = vec![0u8; NONCE_ACCOUNT_LEN];
        data[0..4].copy_from_slice(&1u32.to_le_bytes());
        data[4..8].copy_from_slice(&1u32.to_le_bytes());
        data[8..40].copy_from_slice(auth.as_bytes());
        data[40..72].copy_from_slice(bh.as_bytes());
        data[72..80].copy_from_slice(&5_000u64.to_le_bytes());
        let acc = AccountData {
            lamports: 1_447_680,
            owner: sys,
            executable: false,
            rent_epoch: 0,
            space: 80,
            data,
        };
        let parsed = decode_system_nonce(&acc).expect("nonce must decode");
        assert_eq!(parsed["program"], "nonce");
        assert_eq!(parsed["parsed"]["type"], "initialized");
        assert_eq!(parsed["parsed"]["info"]["authority"], auth.to_string());
        assert_eq!(parsed["parsed"]["info"]["blockhash"], bh.to_string());
        assert_eq!(
            parsed["parsed"]["info"]["feeCalculator"]["lamportsPerSignature"],
            "5000"
        );
    }

    #[test]
    fn decodes_address_lookup_table_locally() {
        let alt_prog: Pubkey = ADDRESS_LOOKUP_TABLE_PROGRAM_ID.parse().unwrap();
        let auth = Pubkey::new([0x33; 32]);
        let k0 = Pubkey::new([0x44; 32]);
        let k1 = Pubkey::new([0x55; 32]);
        let mut data = vec![0u8; ALT_META_LEN + 64];
        data[0..4].copy_from_slice(&1u32.to_le_bytes());
        data[4..12].copy_from_slice(&u64::MAX.to_le_bytes());
        data[12..20].copy_from_slice(&123_456u64.to_le_bytes());
        data[20] = 0;
        data[21] = 1;
        data[22..54].copy_from_slice(auth.as_bytes());
        data[56..88].copy_from_slice(k0.as_bytes());
        data[88..120].copy_from_slice(k1.as_bytes());
        let acc = AccountData {
            lamports: 2_000_000,
            owner: alt_prog,
            executable: false,
            rent_epoch: 0,
            space: data.len() as u64,
            data,
        };
        let parsed = decode_address_lookup_table(&acc).expect("ALT must decode");
        assert_eq!(parsed["program"], "address-lookup-table");
        assert_eq!(parsed["parsed"]["type"], "lookupTable");
        assert_eq!(parsed["parsed"]["info"]["authority"], auth.to_string());
        assert_eq!(
            parsed["parsed"]["info"]["deactivationSlot"],
            u64::MAX.to_string()
        );
        assert_eq!(parsed["parsed"]["info"]["lastExtendedSlot"], "123456");
        assert_eq!(
            parsed["parsed"]["info"]["addresses"],
            json!([k0.to_string(), k1.to_string()])
        );
    }
}
