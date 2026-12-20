use super::*;
use crate::{key, proof::Commitment};
use base64::{Engine, engine::general_purpose::STANDARD};
use lux_wire::types::Pubkey;

const FROM: u64 = 456_560_202;
const END: u64 = 456_616_105;

fn fixture() -> (Census, Vec<Value>) {
    let mut f: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/replay-v1.json")).unwrap();
    let root = STANDARD.decode(f["root"].as_str().unwrap()).unwrap();
    let c = Commitment {
        tree: key(&f["tree"]).unwrap(),
        root: Pubkey::from_slice(&root).unwrap(),
        version: 1,
        depth: 12,
    };
    let mut snap = Census {
        slots: [END; 2],
        ..Default::default()
    };
    snap.entries.insert(c.tree, (c, 4));
    (
        snap,
        std::mem::take(f["transactions"].as_array_mut().unwrap()),
    )
}

fn open(path: &str, from: u64) -> Result<Archive, &'static str> {
    Archive::resume(path, 1 << 20, from, fixture().0)
}

#[test]
fn rejects_gaps_overlaps_wrong_slots_and_incomplete_catalog() {
    let mut a = open(":memory:", 0).unwrap();
    let row = fixture().1[0].to_string();
    assert!(a.commit(1, 2, 0, 0, &[]).is_err());
    assert!(a.commit(0, 0, 0, 0, &[]).is_err());
    assert!(a.commit(0, 1, 2, 0, &[]).is_err());
    assert!(a.commit(0, END, 0, 0, row.as_bytes()).is_err());
    assert!(a.commit(0, END - 1, 1, 1, row.as_bytes()).is_err());
    assert!(a.commit(0, END + 2, 1, 1, &[]).is_err());
    assert_eq!(a.next_slot(), 0);
    a.commit(0, END, 0, 19, &[]).unwrap();
    assert!(a.commit(0, END, 0, 19, &[]).is_err());
    assert!(a.commit(END, END + 1, 1, 1, row.as_bytes()).is_err());
    let status = a.status().unwrap();
    assert_eq!(status["next"], END);
    assert_eq!(status["bytes"], 19);
    assert_eq!(status["blocks"], 0);
    assert_eq!(status["catalog"]["storedPending"], 0);
}

#[test]
fn checkpoint_failure_replays_after_restart_without_double_counting() {
    let path = std::env::temp_dir().join(format!(
        "lux-archive-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let name = path.to_str().unwrap();
    let mut a = open(name, FROM).unwrap();
    let (_, txs) = fixture();
    let input = txs
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    a.db.db
        .execute_batch(
            "CREATE TEMP TRIGGER fail BEFORE UPDATE OF next_slot ON archive_cursor
             BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END;",
        )
        .unwrap();
    assert!(a.commit(FROM, END, 5, 800, input.as_bytes()).is_err());
    assert_eq!(a.next_slot(), FROM);
    let s = a.status().unwrap();
    assert_eq!(s["catalog"]["storedPending"], 4);
    assert_eq!(s["transactions"], 0);
    drop(a);

    assert!(open(name, FROM + 1).is_err());
    let mut a = open(name, FROM).unwrap();
    assert_eq!(a.next_slot(), FROM);
    let summary = a.commit(FROM, END, 5, 800, input.as_bytes()).unwrap();
    assert_eq!(summary["staged"], 0);
    drop(a);
    let mut a = open(name, FROM).unwrap();
    assert_eq!(a.next_slot(), END);
    a.commit(END, END + 1, 1, 12, &[]).unwrap();
    let s = a.status().unwrap();
    assert_eq!(s["from"], FROM);
    assert_eq!(s["next"], END + 1);
    assert_eq!(s["blocks"], 6);
    assert_eq!(s["bytes"], 812);
    assert_eq!(s["transactions"], 5);
    assert_eq!(s["events"], 4);
    assert_eq!(s["staged"], 4);
    assert_eq!(s["catalog"]["ready"], 0);
    drop(a);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn partial_import_deduplicates_before_checkpoint() {
    let mut a = open(":memory:", FROM).unwrap();
    let (_, mut txs) = fixture();
    let mut input = String::new();
    for tx in &mut txs[..3] {
        tx["meta"]["logMessages"] = json!(["x".repeat(180 * 1024)]);
        input.push_str(&format!("{tx}\n"));
    }
    let bad = format!("{input}{}", json!({"slot":FROM}));
    assert!(a.commit(FROM, END, 5, 800, bad.as_bytes()).is_err());
    assert_eq!(a.next_slot(), FROM);
    assert_eq!(a.status().unwrap()["catalog"]["storedPending"], 2);
    let summary = a.commit(FROM, END, 5, 800, input.as_bytes()).unwrap();
    assert_eq!(summary["staged"], 1);
    assert_eq!(a.status().unwrap()["staged"], 3);
}

#[test]
fn page_ceiling_failure_preserves_cursor_and_previous_data() {
    let mut a = open(":memory:", FROM).unwrap();
    let db = &a.db.db;
    let size = a.status().unwrap()["catalog"]["databaseBytes"]
        .as_u64()
        .unwrap();
    let page: u64 = db.query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
    db.execute_batch(&format!("PRAGMA max_page_count={}; CREATE TEMP TRIGGER exhaust BEFORE UPDATE OF next_slot ON archive_cursor BEGIN INSERT INTO node(t,k,v) VALUES(1,1,zeroblob(131072)); END;",size/page)).unwrap();
    assert!(a.commit(FROM, FROM + 1, 1, 512, &[]).is_err());
    assert_eq!(a.next_slot(), FROM);
    assert_eq!(a.status().unwrap()["catalog"]["databaseBytes"], size);
    assert_eq!(a.status().unwrap()["next"], FROM);
    a.db.db.execute_batch("DROP TRIGGER exhaust").unwrap();
    a.commit(FROM, FROM + 1, 1, 512, &[]).unwrap();
}
#[test]
fn separate_selection_retries_and_never_promotes_a_partial_scan() {
    let mut a = open(":memory:", FROM).unwrap();
    a.commit(FROM, FROM + 1, 0, 0, &[]).unwrap();
    a.select().unwrap();
    assert_eq!(a.next_slot(), FROM + 1);
    let tx = fixture().1[0].to_string();
    a.db.db.execute_batch("CREATE TEMP TRIGGER fail_selection BEFORE UPDATE OF next_slot ON archive_selection BEGIN SELECT RAISE(ABORT,'selection'); END;").unwrap();
    assert!(a.commit(FROM + 1, END, 1, 100, tx.as_bytes()).is_err());
    assert_eq!(a.next_slot(), FROM + 1);
    assert_eq!(a.status().unwrap()["staged"], 1);
    a.db.db
        .execute_batch("DROP TRIGGER fail_selection")
        .unwrap();
    a.commit(FROM + 1, END, 1, 100, tx.as_bytes()).unwrap();
    let status = a.status().unwrap();
    assert_eq!(status["selected"]["next"], END);
    assert_eq!(status["next"], FROM + 1);
    assert_eq!(status["selected"]["transactions"], 1);
    assert_eq!(status["selected"]["bytes"], 100);
    assert_eq!(status["transactions"], 0);
    assert_eq!(status["staged"], 1);
    assert_eq!(status["catalog"]["ready"], 0);
    a.select().unwrap();
    assert_eq!(a.next_slot(), END);
}

#[test]
fn selection_tip_survives_retry_and_clears_after_switching_sources() {
    let mut a = open(":memory:", FROM).unwrap();
    a.select().unwrap();
    let tip = "11111111111111111111111111111111";
    a.commit_linked(FROM, FROM + 1, 1, 75, &[], Some(tip))
        .unwrap();
    a.select().unwrap();
    assert_eq!(a.selection_tip().unwrap().as_deref(), Some(tip));
    assert!(a.commit(FROM, FROM + 2, 1, 0, &[]).is_err());
    assert_eq!(a.selection_tip().unwrap().as_deref(), Some(tip));
    a.commit(FROM + 1, FROM + 2, 0, 0, &[]).unwrap();
    assert_eq!(a.selection_tip().unwrap(), None);
}

#[tokio::test]
async fn open_cached_reuses_sqlite_census_without_rpc() {
    let path = std::env::temp_dir().join(format!(
        "lux-census-cache-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let name = path.to_str().unwrap();
    let (snap, _) = fixture();
    let mut a = Archive::resume(name, 1 << 20, FROM, snap).unwrap();
    census_cache::save(&mut a.db.db, &a.snap, census_cache::now_unix()).unwrap();
    drop(a);

    // Unreachable port proves zero RPC calls are made when cached census is fresh.
    let dead = Source::new("http://127.0.0.1:1").unwrap();
    let reopened = Archive::open_cached(&dead, name, 1 << 20, FROM, 3600, Some(END))
        .await
        .unwrap();
    assert_eq!(reopened.next_slot(), FROM);
    assert_eq!(reopened.status().unwrap()["catalog"]["trees"], 1);
    drop(reopened);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn bulk_staging_defers_indexes_blocks_serving_and_finalizes_identically() {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let std_path = std::env::temp_dir().join(format!("lux-std-{}-{ts}.db", std::process::id()));
    let blk_path = std::env::temp_dir().join(format!("lux-blk-{}-{ts}.db", std::process::id()));
    let (snap, txs) = fixture();
    let c = snap.entries.values().next().unwrap().0;
    let input = txs
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");

    let mut std_a = open(std_path.to_str().unwrap(), FROM).unwrap();
    std_a.commit(FROM, END, 4, 400, input.as_bytes()).unwrap();
    let std_root = std_a.db.root(c).unwrap();

    let mut blk_a = open(blk_path.to_str().unwrap(), FROM).unwrap();
    blk_a.enable_bulk(16).unwrap();
    assert!(blk_a.is_bulk());
    blk_a.commit(FROM, END, 4, 400, input.as_bytes()).unwrap();
    // Bulk mode skips Merkle node updates and secondary indexes during backfill.
    let node_count: u64 = blk_a
        .db
        .db
        .query_row("SELECT count(*) FROM node", [], |r| r.get(0))
        .unwrap();
    assert_eq!(node_count, 0);
    let idx_count: u64 = blk_a
        .db
        .db
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='index' AND name IN ('asset_id','holder','collection')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(idx_count, 0);
    assert!(blk_a.db.ensure_finalized().is_err());

    // Re-importing the exact same range in bulk mode deduplicates cleanly.
    let rep = blk_a
        .db
        .import_with_mode(vec![(c, crate::events::decode(c, &txs[0]).unwrap())], true)
        .unwrap();
    assert_eq!(rep, 0);

    // Finalize rebuilds Merkle nodes and secondary indexes bit-for-bit identical to standard.
    let fin = blk_a.finalize().unwrap();
    assert_eq!(fin["finalized"], true);
    assert_eq!(fin["treesRebuilt"], 1);
    assert!(!blk_a.is_bulk());
    assert!(blk_a.db.ensure_finalized().is_ok());
    assert_eq!(blk_a.db.root(c).unwrap(), std_root);

    let read_nodes = |conn: &rusqlite::Connection| -> Vec<(u32, Vec<u8>)> {
        let mut st = conn.prepare("SELECT k, v FROM node ORDER BY k").unwrap();
        st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    assert_eq!(read_nodes(&std_a.db.db), read_nodes(&blk_a.db.db));

    drop(std_a);
    drop(blk_a);
    std::fs::remove_file(std_path).unwrap();
    std::fs::remove_file(blk_path).unwrap();
}
