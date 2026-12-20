use super::*;
use sha2::{Digest, Sha256};

fn section(body: &[u8]) -> Vec<u8> {
    let mut node = vec![(36 + body.len()) as u8, 1, 0x71, 0x12, 32];
    node.extend(Sha256::digest(body));
    node.extend(body);
    node
}

#[test]
fn rejects_partial_or_substituted_blocks() {
    let block = section(&[0x85, 2, 7, 0x80, 0x80, 0x80]);
    assert!(jetstreamer::decode(7, &block, &mut Vec::new()).is_ok());
    assert!(jetstreamer::decode(8, &block, &mut Vec::new()).is_err());
    for end in 0..block.len() {
        assert!(jetstreamer::decode(7, &block[..end], &mut Vec::new()).is_err());
    }
    let mut b = block.clone();
    b[10] ^= 1;
    assert!(jetstreamer::decode(7, &b, &mut Vec::new()).is_err());
    assert!(jetstreamer::decode(7, &[block.clone(), block].concat(), &mut Vec::new()).is_err());
}
#[test]
fn range_must_be_exact() {
    assert!(transport::matches_range("bytes 12-23/48", 12, 12));
    for bad in [
        "bytes 12-22/48",
        "bytes 11-22/48",
        "bytes 12-23/23",
        "bytes 12-23/*",
        "bytes 12-23/48 junk",
    ] {
        assert!(!transport::matches_range(bad, 12, 12));
    }
}
#[test]
fn reads_skipped_slots_without_guessing() {
    let mut records = vec![0; 36];
    records[0..8].copy_from_slice(&59u64.to_le_bytes());
    records[8..12].copy_from_slice(&112u32.to_le_bytes());
    assert_eq!(jetstreamer::range(&records, 0).unwrap(), Some((59, 112)));
    assert_eq!(jetstreamer::range(&records, 1).unwrap(), None);
    assert!(jetstreamer::range(&records, 3).is_err());
}

#[test]
#[ignore = "set LUX_TEST_CAR_DIR to a folder containing <slot>.car samples"]
fn decode_samples() {
    for file in std::fs::read_dir(std::env::var("LUX_TEST_CAR_DIR").unwrap()).unwrap() {
        let path = file.unwrap().path();
        if path.extension().is_none_or(|x| x != "car") {
            continue;
        }
        let slot = path.file_stem().unwrap().to_str().unwrap().parse().unwrap();
        let data = std::fs::read(&path).unwrap();
        let mut out = vec![];
        let n = jetstreamer::decode(slot, &data, &mut out)
            .unwrap_or_else(|e| panic!("slot {slot}: {e}"));
        println!(
            "slot={slot} bytes={} transactions={n} matched={}",
            data.len(),
            out.iter().filter(|&&b| b == 10).count()
        );
        for v in [
            include_str!("../../../tests/fixtures/replay-v1.json"),
            include_str!("../../../tests/fixtures/replay-v2.json"),
        ] {
            let fixture: serde_json::Value = serde_json::from_str(v).unwrap();
            let tx = &fixture["transactions"][0];
            if tx["slot"] == slot {
                let got = std::str::from_utf8(&out)
                    .unwrap()
                    .lines()
                    .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
                    .find(|r| {
                        r["transaction"]["signatures"][0] == tx["transaction"]["signatures"][0]
                    })
                    .unwrap();
                for (i, g) in tx["meta"]["innerInstructions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .enumerate()
                {
                    for (j, ix) in g["instructions"].as_array().unwrap().iter().enumerate() {
                        assert_eq!(
                            ix["data"],
                            got["meta"]["innerInstructions"][i]["instructions"][j]["data"]
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn revoked_permit_stops_the_reader() {
    let path = std::env::temp_dir().join(format!("lux-permit-{}", std::process::id()));
    let reader = Reader::new(Some(path.clone()), 4096).unwrap();
    let file = std::fs::File::create_new(&path).unwrap();
    assert!(reader.check().is_ok());
    file.set_modified(std::time::SystemTime::UNIX_EPOCH)
        .unwrap();
    assert!(reader.check().is_err());
    drop(file);
    std::fs::remove_file(path).unwrap();
    assert!(reader.check().is_err());
}

#[test]
fn planned_range_does_not_span_disjoint_bytes() {
    let mut bytes = Vec::new();
    for (offset, n) in [(0u64, 0u32), (59, 40), (0, 0), (99, 32), (300, 90)] {
        bytes.extend(offset.to_le_bytes());
        bytes.extend(n.to_le_bytes());
    }
    let b = Batch::plan(100, &bytes).unwrap();
    assert_eq!((b.start, b.end, b.offset, b.bytes), (100, 104, 59, 72));
    assert_eq!(b.blocks, [(101, 40), (103, 32)]);
    assert_eq!(Batch::plan(104, &bytes[48..]).unwrap().end, 105);
}

#[test]
fn rejects_excess_detached_frames_before_staging() {
    let mut slot = Vec::new();
    for i in 0..=4096u16 {
        let [a, b] = i.to_be_bytes();
        slot.extend(section(&[0x85, 6, 0xf6, 0xf6, 0xf6, 0x42, a, b]));
    }
    slot.extend(section(&[0x85, 2, 7, 0x80, 0x80, 0x80]));
    assert!(jetstreamer::decode(7, &slot, &mut Vec::new()).is_err());
}

#[test]
fn accepts_large_epoch_rewards_frame_block_over_8mib() {
    // Pre-SIMD-0118 epoch boundary blocks carry 22-54 MiB of staking rewards in kind=6 frames.
    let mut slot = Vec::new();
    let payload_len = 1 << 20;
    for i in 0..10u8 {
        let mut body = Vec::with_capacity(16 + payload_len);
        body.extend([0x85, 6, 0xf6, 0xf6, 0xf6, 0x5a]);
        body.extend((payload_len as u32).to_be_bytes());
        body.resize(body.len() + payload_len, i);
        let mut sec = Vec::new();
        let mut n = 36 + body.len();
        while n >= 0x80 {
            sec.push((n as u8 & 0x7f) | 0x80);
            n >>= 7;
        }
        sec.push(n as u8);
        sec.extend([1, 0x71, 0x12, 32]);
        sec.extend(Sha256::digest(&body));
        sec.extend(body);
        slot.extend(sec);
    }
    slot.extend(section(&[0x85, 2, 18, 0x80, 0x80, 0x80]));
    assert_eq!(jetstreamer::decode(18, &slot, &mut Vec::new()).unwrap(), 0);
}

#[test]
fn selects_only_confirmed_slots_and_rejects_a_missing_record() {
    let mut records = vec![0; 4 * 12];
    for i in [0, 1, 3] {
        let row = &mut records[i * 12..(i + 1) * 12];
        row[..8].copy_from_slice(&(100 + i as u64 * 5).to_le_bytes());
        row[8..].copy_from_slice(&5_u32.to_le_bytes());
    }
    assert!(mask(100, &mut records.clone(), &[102].into()).is_err());
    mask(100, &mut records, &[101, 103].into()).unwrap();
    let b = Batch::plan(100, &records).unwrap();
    assert_eq!((b.offset, b.bytes, b.end), (105, 5, 103));
    assert_eq!(b.blocks, vec![(101, 5)]);
    assert_eq!(
        Batch::plan(103, &records[36..]).unwrap().blocks,
        vec![(103, 5)]
    );
}

#[test]
fn stream_disallows_bad_credentials_and_truncated_blocks() {
    use super::stream::*;
    assert!(endpoint("http://example.org/stream").is_err());
    assert!(endpoint("https://user@example.org/stream").is_err());
    assert!(endpoint("https://example.org/stream?key=value").is_err());
    assert!(endpoint("https://example.org/finalized-stream").is_ok());
    let line = |slot: u64, parent: u64| {
        format!(
            "{}\n",
            serde_json::json!({"header":{"number":slot,
        "hash":"11111111111111111111111111111111","parentNumber":parent,"parentHash":"11111111111111111111111111111111"}})
        )
    };
    let good = line(12, 10) + &line(14, 12);
    let batch = parse(good.as_bytes(), 11, 15, None).unwrap();
    assert_eq!(batch.end, 15);
    assert_eq!(batch.scanned, 0);
    for bad in [
        String::new(),
        line(10, 9),
        line(15, 9),
        line(13, 10) + &line(13, 10),
        line(13, 10) + &line(12, 10),
        good.trim_end().to_string(),
        line(12, 10) + "{\n",
        // Slot 13 cannot vanish when slot 14 names it as parent.
        line(12, 10) + &line(14, 13),
        line(14, 13),
        line(12, 10) + &line(14, 11),
    ] {
        assert!(parse(bad.as_bytes(), 11, 15, None).is_err());
    }
    assert!(parse(line(14, 12).as_bytes(), 13, 15, Some("wrong")).is_err());
    assert!(parse(line(14, 12).as_bytes(), 13, 15, Some(&batch.hash)).is_ok());
}
