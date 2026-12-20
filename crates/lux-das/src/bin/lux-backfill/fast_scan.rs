//! Zero-allocation wire pre-scan for raw Solana transactions.
//! Provably skips valid non-Bubblegum transactions without ALTs so the common
//! path avoids heap allocations and zstd metadata decompression.
use lux_wire::types::Pubkey;

fn short_u16(input: &mut &[u8]) -> Option<usize> {
    let mut val = 0usize;
    let mut shift = 0u32;
    for i in 0..3 {
        let (&b, rest) = input.split_first()?;
        *input = rest;
        if i == 2 && b > 3 {
            return None;
        }
        val |= usize::from(b & 0x7f) << shift;
        if b < 0x80 {
            return Some(val);
        }
        shift += 7;
    }
    None
}

/// Returns `true` only when `raw` is a structurally complete legacy or v0
/// transaction with zero address-table lookups whose static keys do not include
/// `program`. Any anomaly, ALT lookup, TxV1, or match returns `false` so the
/// full decoder validates or rejects it.
pub fn can_skip(raw: &[u8], program: &Pubkey) -> bool {
    if raw.first() == Some(&0x81) {
        return false;
    }
    let mut s = raw;
    let Some(num_sigs) = short_u16(&mut s) else {
        return false;
    };
    if num_sigs == 0 || num_sigs > 255 {
        return false;
    }
    let Some((_, rest)) = s.split_at_checked(num_sigs * 64) else {
        return false;
    };
    s = rest;
    let Some(&first) = s.first() else {
        return false;
    };
    let versioned = first & 0x80 != 0;
    if versioned {
        if first & 0x7f != 0 {
            return false;
        }
        s = &s[1..];
    }
    if s.len() < 3 || usize::from(s[0]) != num_sigs {
        return false;
    }
    s = &s[3..];
    let Some(num_keys) = short_u16(&mut s) else {
        return false;
    };
    let Some((keys_bytes, rest)) = s.split_at_checked(num_keys * 32) else {
        return false;
    };
    if keys_bytes.as_chunks::<32>().0.contains(&program.0) {
        return false;
    }
    s = rest;
    let Some((_, rest)) = s.split_at_checked(32) else {
        return false;
    };
    s = rest;
    let Some(num_ix) = short_u16(&mut s) else {
        return false;
    };
    for _ in 0..num_ix {
        let Some((&prog, rest)) = s.split_first() else {
            return false;
        };
        if usize::from(prog) >= num_keys {
            return false;
        }
        s = rest;
        let Some(n_acct) = short_u16(&mut s) else {
            return false;
        };
        let Some((_, rest)) = s.split_at_checked(n_acct) else {
            return false;
        };
        s = rest;
        let Some(n_data) = short_u16(&mut s) else {
            return false;
        };
        let Some((_, rest)) = s.split_at_checked(n_data) else {
            return false;
        };
        s = rest;
    }
    if versioned {
        let Some(num_lookups) = short_u16(&mut s) else {
            return false;
        };
        if num_lookups != 0 {
            return false;
        }
    }
    s.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_tx(program: Pubkey, versioned: bool, with_lookup: bool) -> Vec<u8> {
        let mut b = vec![1];
        b.extend([7; 64]);
        if versioned {
            b.push(0x80);
        }
        b.extend([1, 0, 1, 2]);
        b.extend([3; 32]);
        b.extend(program.0);
        b.extend([4; 32]); // blockhash
        b.extend([1, 1, 1, 0, 2, 0, 1]); // 1 ix
        if versioned {
            if with_lookup {
                b.push(1);
                b.extend([5; 32]);
                b.extend([1, 6, 1, 7]);
            } else {
                b.push(0);
            }
        }
        b
    }

    #[test]
    fn skips_only_valid_non_matching_transactions_without_lookups() {
        let target = Pubkey([99; 32]);
        let other = Pubkey([8; 32]);
        assert!(can_skip(&build_tx(other, false, false), &target));
        assert!(can_skip(&build_tx(other, true, false), &target));
        assert!(!can_skip(&build_tx(target, false, false), &target));
        assert!(!can_skip(&build_tx(other, true, true), &target));

        let mut trailing = build_tx(other, false, false);
        trailing.push(0);
        assert!(!can_skip(&trailing, &target));

        let truncated = build_tx(other, false, false);
        assert!(!can_skip(&truncated[..truncated.len() - 1], &target));
    }
}
