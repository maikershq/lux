---
date: 2026-12-20
type: story
status: active
---

# Archive replay measurements

**The index is partial.** The [archive worker](../specs/01a290d445957006-archive-backfill.md) checked eight early trees and advanced a contiguous scan. None of the following measurements establishes chain-wide readiness. All times are UTC on December 20, 2026.

## Targeted early history

Apple M4 Max, macOS. Ran the [release build](../specs/01a290d445957006-archive-backfill.md#run) on a fresh SQLite file from 00:31:30 to 00:33:28.

```bash
export LUX_DAS_RPC=https://api.mainnet-beta.solana.com
/usr/bin/time -l target/release/lux-backfill --from 182722276 --until 182722292 \
  --sparse-prefix --max-mib 256 --kib-per-sec 8192 --index-db seed.db
```

A mainnet census at slots 483602558 and 483602560 found 9,407 active trees. The first active tree in the inventory was created at slot 176444475. Eight trees predated slot 182722276. For those eight trees, signature history located 129 distinct block slots. Fetching their CAR ranges required **206,371,803 bytes**. Every earlier tree reached its expected sequence and passed the finalized active-root check. The prefix took 112.43 seconds including census, signature lookup and root checks. Some targeted blocks were later than the origin and included unrelated trees. Their changes deduplicate during contiguous replay.

For scale, the contiguous CAR span from 176444475 to 182722276 would cover approximately **9.54 TB**. At 00:35:30–00:35:33 on the same Mac, measured the start and end offsets from the respective 12-byte records at `https://files.old-faithful.net/{epoch}/epoch-{epoch}-slot-ranges.raw`. Sum the `Content-Length` from HTTP HEAD for `epoch-{epoch}.car` in epochs 408 through 421, subtract the starting offset in epoch 408 and add the ending offset in epoch 422. Result was 9,544,230,358,930 bytes including intervening headers. This comparison applies only to sparse history where all earlier roots can be checked.

The same run continued across 16 slot positions, including one skipped slot. Across both phases it scanned 319,874 transactions, staged 345 unique changes on 31 trees and left 339 live positions in a 1,441,792-byte SQLite file. The eight checked trees accounted for 115 changes. Peak process RSS was 39,829,504 bytes. The process took 117.18 seconds. SQLite `PRAGMA integrity_check` returned `ok`.

## Restart and continuous replay

On the same Mac from 00:37:14 to 00:37:41, copied the closed file and repeated the previous command with the copy and `--until 182722420`. The process resumed at 182722292 and retained the verified prefix. It read 127 blocks in 128 slot positions, scanning 259,173 transactions in 27.08 seconds, with a peak RSS of 52,330,496 bytes. The contiguous byte counter grew by 191,698,173 and the unique change counter grew from 345 to 520. SQLite passed the integrity check again.

On Windows x86-64, a separate copy of the same closed seed resumed at 182722292. A single worker ran from 00:35:51 to 00:36:12 with the same origin and prefix option, `--seconds 20 --kib-per-sec 4096` and no explicit end. The progress log reported 100,335 transactions scanned, 75,655,039 additional CAR bytes, 16 new changes and 20.779 seconds elapsed. The last checkpoint was 182722344. The supervisor sampled a peak working set of 31,477,760 bytes using `Process.PeakWorkingSet64`. A second window resumed there and yielded to disk pressure at 182722372 with 496 total changes staged. No full-history ETA follows from these short runs.

## Fidelity and failure checks

- Repeated the one-block [example](../specs/01a290d445957006-archive-backfill.md#run) with separate databases at slots 456616104 and 478750717. On the Mac at 00:28:38–00:28:42, the V1 block produced 71 changes and the V2 block produced one.
- Save the corresponding exact CAR ranges as `<slot>.car` in a temporary directory. Set `LUX_TEST_CAR_DIR` to that directory. Run `cargo test --locked -p lux-das --features archive --bin lux-backfill decode_samples -- --ignored --nocapture`. The matching transaction signatures and inner instruction bytes agreed with the two [mainnet fixtures](../../crates/lux-das/tests/fixtures). Only the DAS projection survives in SQLite. CAR data and temporary files remain outside git.
- Run `cargo test --locked --workspace --features lux-das/archive`. The suite covers corrupted or incomplete blocks, oversized frame sets, disjoint ranges, expired permits, missing sequences, full storage, interrupted commits and repeated import. The existing [proof tests](../../crates/lux-das/src/compact_tests.rs) independently compare sibling bytes to an uncompressed reference tree.
- Changing SQLite temporary storage after creating temporary tables discarded the serving-set table during development. The final implementation keeps the connection's original temporary storage mode. A separate process-wide SQLite heap ceiling and disabled cache spilling bound dirty-page memory. Set the main-file budget below the total disk allowance. Temporary files, recovery journals and snapshots require their own headroom.

**Limitations.** Slot ranges and the archive itself are external data sources. CID checks cannot establish that the mirror indexed every transaction. Live comparison against finalized sequence numbers and roots remains required before publication. Source scans, USB contention and sparse change density can dominate time. Monitor actual slot advancement, transferred bytes and verified coverage separately.
