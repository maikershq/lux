//! Project only the RPC fields consumed by the DAS import and event decoders.
use lux_wire::{tx::decode_versioned_tx, types::Pubkey};
use serde_json::{Value, json};
use std::{
    io::{self, ErrorKind},
    sync::LazyLock,
};

// Field numbers follow Agave storage-proto/proto/confirmed_block.proto.
// Skip unrelated fields in place, including packed balances, logs and rewards.
static BUBBLEGUM: LazyLock<Pubkey> = LazyLock::new(|| {
    "BGUMAp9Gq7iTEuizy4pqaxsTyUCBK68MDfK752saRPUY"
        .parse()
        .unwrap()
});
const MAX_META: usize = 1 << 20;

fn invalid() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        "invalid archive transaction or metadata",
    )
}

fn varint(input: &mut &[u8]) -> io::Result<u64> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let (&b, rest) = input.split_first().ok_or_else(invalid)?;
        *input = rest;
        if shift == 63 && b > 1 {
            return Err(invalid());
        }
        value |= u64::from(b & 127) << shift;
        if b < 128 {
            return Ok(value);
        }
    }
    Err(invalid())
}

enum Field<'a> {
    Number(u64),
    Bytes(&'a [u8]),
    Fixed,
}

impl<'a> Field<'a> {
    fn index(self) -> io::Result<u8> {
        let Self::Number(n) = self else {
            return Err(invalid());
        };
        n.try_into().map_err(|_| invalid())
    }

    fn bytes(self) -> io::Result<&'a [u8]> {
        let Self::Bytes(b) = self else {
            return Err(invalid());
        };
        Ok(b)
    }
}

fn fields<'a>(
    mut data: &'a [u8],
    mut visit: impl FnMut(u32, Field<'a>) -> io::Result<()>,
) -> io::Result<()> {
    while !data.is_empty() {
        let tag = u32::try_from(varint(&mut data)?).map_err(|_| invalid())?;
        if tag < 8 {
            return Err(invalid());
        }
        let kind = tag & 7;
        let field = match kind {
            0 => Field::Number(varint(&mut data)?),
            1 | 2 | 5 => {
                let size = match kind {
                    1 => 8,
                    5 => 4,
                    _ => usize::try_from(varint(&mut data)?).map_err(|_| invalid())?,
                };
                let (bytes, rest) = data.split_at_checked(size).ok_or_else(invalid)?;
                data = rest;
                if kind == 2 {
                    Field::Bytes(bytes)
                } else {
                    Field::Fixed
                }
            }
            _ => return Err(invalid()),
        };
        visit(tag >> 3, field)?;
    }
    Ok(())
}

#[derive(Default)]
struct Meta<'a> {
    failed: bool,
    unavailable: bool,
    writable: Vec<Pubkey>,
    readonly: Vec<Pubkey>,
    groups: Vec<&'a [u8]>,
}

fn metadata(data: &[u8]) -> io::Result<Meta<'_>> {
    if data.is_empty() || data.len() > MAX_META {
        return Err(invalid());
    }
    let mut m = Meta::default();
    fields(data, |tag, field| {
        match tag {
            1 => {
                field.bytes()?;
                m.failed = true;
            }
            5 => {
                if m.groups.len() >= 256 {
                    return Err(invalid());
                }
                m.groups.push(field.bytes()?);
            }
            10 => m.unavailable = field.index()? != 0,
            12 | 13 => {
                let keys = if tag == 12 {
                    &mut m.writable
                } else {
                    &mut m.readonly
                };
                if keys.len() >= 256 {
                    return Err(invalid());
                }
                keys.push(Pubkey::from_slice(field.bytes()?).map_err(|_| invalid())?);
            }
            _ => {}
        }
        Ok(())
    })?;
    Ok(m)
}

struct Calls<'a> {
    keys: &'a [Pubkey],
    matched: bool,
    count: usize,
}

impl Calls<'_> {
    fn instruction(
        &mut self,
        program: u8,
        accounts: &[u8],
        data: &[u8],
        height: Option<u8>,
    ) -> io::Result<Value> {
        self.count += 1;
        if self.count > 512
            || data.len() > 10_240
            || accounts.len() > 256
            || height == Some(0)
            || accounts.iter().any(|&i| usize::from(i) >= self.keys.len())
        {
            return Err(invalid());
        }
        self.matched |= self.keys.get(usize::from(program)).ok_or_else(invalid)? == &*BUBBLEGUM;
        Ok(
            json!({"programIdIndex":program, "accounts":accounts, "data":bs58::encode(data).into_string(), "stackHeight":height}),
        )
    }

    fn inner(&mut self, input: &[u8]) -> io::Result<Value> {
        let (mut program, mut accounts, mut data, mut height) = (0, &[][..], &[][..], None);
        fields(input, |tag, field| {
            match tag {
                1 => program = field.index()?,
                2 => accounts = field.bytes()?,
                3 => data = field.bytes()?,
                4 => height = Some(field.index()?),
                _ => {}
            }
            Ok(())
        })?;
        self.instruction(program, accounts, data, height)
    }
}

pub fn project(slot: u64, raw: &[u8], meta: &[u8]) -> io::Result<Option<Value>> {
    if raw.len() > lux_wire::tx::max_tx_wire_size(raw) {
        return Err(invalid());
    }
    if crate::fast_scan::can_skip(raw, &BUBBLEGUM) {
        return Ok(None);
    }
    let tx = decode_versioned_tx(raw).map_err(|_| invalid())?;
    if tx.raw_bytes.len() != raw.len()
        || tx.signatures.is_empty()
        || tx.signatures.len() != usize::from(tx.num_required_signatures)
        || (raw[0] != 0x81 && tx.version.is_some_and(|v| v != 0))
    {
        return Err(invalid());
    }
    let mut keys = tx.static_account_keys;
    let n = keys.len();
    let lookups = tx.address_table_lookups;
    if lookups.is_empty() && !keys.contains(&BUBBLEGUM) {
        return Ok(None);
    }
    let unpacked;
    let meta = if meta.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        unpacked = zstd::bulk::decompress(meta, MAX_META)?;
        &unpacked[..]
    } else {
        meta
    };
    let m = metadata(meta)?;
    if m.failed {
        return Ok(None);
    }
    if m.writable.len()
        != lookups
            .iter()
            .map(|t| t.writable_indexes.len())
            .sum::<usize>()
        || m.readonly.len()
            != lookups
                .iter()
                .map(|t| t.readonly_indexes.len())
                .sum::<usize>()
        || n + m.writable.len() + m.readonly.len() > 256
    {
        return Err(invalid());
    }
    keys.extend_from_slice(&m.writable);
    keys.extend_from_slice(&m.readonly);
    if !keys.contains(&BUBBLEGUM) {
        return Ok(None);
    }
    if m.unavailable {
        return Err(invalid());
    }

    let mut calls = Calls {
        keys: &keys,
        matched: false,
        count: 0,
    };
    let mut outer = Vec::new();
    for ix in tx.instructions {
        outer.push(calls.instruction(ix.program_id_index, &ix.accounts, &ix.data, Some(1))?);
    }
    let mut groups = Vec::new();
    let mut previous = None;
    for group in m.groups {
        // Proto3 omits a zero index for the first outer instruction.
        let mut index = 0;
        let mut instructions = Vec::new();
        fields(group, |tag, field| {
            match tag {
                1 => index = field.index()?,
                2 => instructions.push(calls.inner(field.bytes()?)?),
                _ => {}
            }
            Ok(())
        })?;
        if usize::from(index) >= outer.len() || previous.is_some_and(|p| p >= index) {
            return Err(invalid());
        }
        previous = Some(index);
        groups.push(json!({"index":index,"instructions":instructions}));
    }
    if !calls.matched {
        return Ok(None);
    }
    Ok(Some(json!({
        "slot":slot,
        "transaction":{"signatures":tx.signatures,"message":{"accountKeys":&keys[..n],"instructions":outer}},
        "meta":{"err":null,"loadedAddresses":{"writable":m.writable,"readonly":m.readonly},"innerInstructions":groups}
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    const PROGRAM: &str = "BGUMAp9Gq7iTEuizy4pqaxsTyUCBK68MDfK752saRPUY";

    fn raw(program: Pubkey, lookup: bool) -> Vec<u8> {
        let mut b = vec![1];
        b.extend([7; 64]);
        if lookup {
            b.push(0x80)
        }
        b.extend([1, 0, 1, 2]);
        b.extend([3; 32]);
        b.extend(program.0);
        b.extend([4; 32]);
        b.extend([1, 1, 1, 0, 2, 0, 1]);
        if lookup {
            b.push(1);
            b.extend([5; 32]);
            b.extend([1, 6, 1, 7]);
        }
        b
    }

    #[test]
    fn direct_call_needs_success_and_complete_evidence() {
        let mut raw = raw(PROGRAM.parse().unwrap(), false);
        let tx = project(76, &raw, &[16, 1]).unwrap().unwrap();
        assert_eq!(tx["slot"], 76);
        assert_eq!(
            tx["transaction"]["signatures"],
            json!([bs58::encode([7; 64]).into_string()])
        );
        assert_eq!(
            tx["transaction"]["message"]["accountKeys"],
            json!([Pubkey([3; 32]), PROGRAM])
        );
        assert_eq!(
            tx["transaction"]["message"]["instructions"][0]["data"],
            "12"
        );
        assert!(project(76, &raw, &[10, 3, 10, 1, 1]).unwrap().is_none());
        for malformed in [
            &[][..],
            &[80, 1],
            &[42, 5, 0],
            &[42, 2, 8, 1],
            &[0],
            &[0xff; 11],
        ] {
            assert!(project(76, &raw, malformed).is_err());
        }
        raw.push(0);
        assert!(project(76, &raw, &[16, 1]).is_err());
    }

    #[test]
    fn loaded_cpi_keeps_group_zero_and_optional_heights() {
        let raw = raw(Pubkey([9; 32]), true);
        let mut meta = vec![42, 16, 18, 8, 8, 3, 18, 1, 2, 26, 1, 0, 18, 4, 8, 1, 32, 3];
        assert!(project(77, &raw, &meta).is_err());
        meta.extend([106, 32]);
        meta.extend(PROGRAM.parse::<Pubkey>().unwrap().0);
        meta.extend([98, 32]);
        meta.extend([6; 32]);
        let packed = zstd::bulk::compress(&meta, 1).unwrap();
        let tx = project(77, &raw, &packed).unwrap().unwrap();
        assert_eq!(
            tx["meta"]["loadedAddresses"],
            json!({"writable":[Pubkey([6;32])],"readonly":[PROGRAM]})
        );
        assert_eq!(
            tx["meta"]["innerInstructions"],
            json!([{"index":0,"instructions":[
                {"programIdIndex":3,"accounts":[2],"data":"1","stackHeight":null},
                {"programIdIndex":1,"accounts":[],"data":"","stackHeight":3}
            ]}])
        );
        assert!(project(77, &raw, &packed[..packed.len() - 1]).is_err());
    }

    #[test]
    fn skips_unknown_fields_but_limits_expansion() {
        let tx = raw(*BUBBLEGUM, false);
        let mut meta = vec![16, 1, 0x99, 1];
        meta.extend([0; 8]);
        meta.extend([0xa5, 1, 1, 2, 3, 4]);
        assert!(project(1, &tx, &meta).unwrap().is_some());
        // A well-framed length-delimited log one MiB long.
        meta.extend([50, 0x80, 0x80, 0x40]);
        meta.resize(meta.len() + MAX_META, b'x');
        let packed = zstd::bulk::compress(&meta, 1).unwrap();
        assert!(project(1, &tx, &meta).is_err());
        assert!(project(1, &tx, &packed).is_err());
    }

    #[test]
    fn skips_unrelated_transactions_before_unpacking_and_ignores_mentions() {
        assert!(
            project(1, &raw(Pubkey([8; 32]), false), &[0xff])
                .unwrap()
                .is_none()
        );
        let mut tx = raw(Pubkey([8; 32]), false);
        tx[69..101].copy_from_slice(&PROGRAM.parse::<Pubkey>().unwrap().0);
        assert!(project(1, &tx, &[16, 1]).unwrap().is_none());
    }
}
