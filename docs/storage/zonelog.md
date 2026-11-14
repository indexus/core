# zonelog: records without bbolt

Decision note, 2026-11-14. `internal/zonelog` is a prototype, wired to
nothing. This page says what it is, what it measured against today's storage,
and what replacing bbolt would take.

## Recommendation

**Replace bbolt for records. Do not spend the IXR1 flat-key work on bbolt.**

- Disk: zonelog holds the records at 1.04 to 1.18 times their raw bytes.
  Today's store holds them at 8 times (vegetation) and 27 times (DVF). bbolt
  with IXR1 and flat keys, mocked here without any authority code, still
  holds them at 3 and 9 times: the B+tree pages and the three side tables
  (receipts, zones, requests) cost more than the JSON did.
- Writes: 54 000 inserts/s against 4 300 to 7 300. The flat-key mock is not
  faster than today (5 000): the cost is the bbolt commit, not the encoding.
- Memory: 244 MB resident with 1.5 M records and the same with 4.6 M. bbolt
  maps the file: 1.9 to 2.5 GB resident for the same 1.5 M records.
- Zone sums: 0.2 ms at any depth from the segments. The stores on bbolt scan
  the zone (0.1 s to 18 s at the root), which is why the node keeps a summary
  tree in memory and pushes between parents.

What bbolt does better: it opens in 2 ms after a kill (zonelog replays its
log: 0.8 s, a constant), it takes large payloads faster without history
(4 400/s against 2 100/s for 20 to 60 KB), and it is a known engine. zonelog
is 1 940 lines of new storage code that must earn the same trust.

## Design

```text
log        one append-only file set. A frame is one batch of mutations:
           u32 bytes | u32 CRC-32C | first seq | count | (request id, key, IXR1 value)...
           A frame is whole or absent after a crash. One fsync covers every
           frame appended while the previous fsync ran (group commit).
memtable   a skiplist of the rows not yet in a segment (32 MB).
segments   immutable files sorted by key. NNN.seg: pages of 64 to 256 rows as
           columns (key heads, flags, seq, weight, one column per metric,
           ids), then the page index and a Bloom filter. NNN.val: payloads.
manifest   which segments exist and the seq they cover. Replaced by rename.
```

**Key.** `collection number (2 B) | location bits (12 B) | depth (1 B) | id`.
Sorted as bytes, everything at or below a zone is one range, and a zone and
its first child (same bits) are kept apart by the depth byte (ZONE-ID-1).

**Write.** Look up the stored version of the key (memtable, then segments
through their filters), put the row in the memtable, append the frame, fsync.
A full memtable becomes a segment in the background; four neighbouring
segments of the same size class merge into one. A writer waits when the
previous memtable is still being written. No timer and no goroutine exist
while nothing is written.

**History and receipts are the log.** There is no history table and no
receipt table. A retry is recognised in two ways: its request id is among the
last 262 144 (rebuilt from the log at open), or its bytes equal the stored
record. The log keeps 64 MB behind the segments for this and for handoff
replay, then drops its oldest file.

**Zone sums are read, not maintained.** Every row adds to the sums of its
range. A write over a version that sits in an older segment also stores a
*retraction* row (the old weight and metrics, negated), so the sum of a range
is the plain sum of its rows in every segment and the memtable: Abelian, no
"which version wins". A merge drops a retraction together with the version
it cancels. The index keeps the sums of each page, and of each run of 64
pages; a page ends early where keys cross a zone boundary, so the children of
a large zone start on page boundaries. `Children(zone)` is 65 neighbouring
ranges answered from the index, plus at most a few pages for small zones.

Page sums, not a prefix-sum column: the difference of two running float64
totals loses bits (a zone that sums to 0 would read 1e-7); sums of whole
pages do not.

**Can this replace the summary radix and the pushes?** For zones whose
records are on this disk, yes: count, weight and metric sums of any zone and
of its 64 children come from the store, exact after every acknowledged write,
with nothing to fold, repair or rebuild at startup. Two parts stay:
children held by another vnode still send a contribution (it could be stored
as one weighted record at the child's location, and then be summed like any
row); and the key rule of query.md ("one location below this child") needs
the first and last key of each range, two index lookups that are not built.

## Measured

`scripts/storebench.sh` (harness: `internal/zonelog/compare`). Same generated
records for every store, one process per store, real fsync, 2 vCPU Xeon
2.1 GHz, 8 GB, ext4 on a virtual disk. 1 000 000 vegetation records (depth-5
locations, 13 metrics, 200 B payload), 20 000 with 20 to 60 KB payloads,
500 000 DVF-like (depth 16, clustered, 5 metrics, no payload). Raw record =
IXR1 value plus flat key: 339 B, 39 907 B and 74 B.

`bbolt` and `no-history` are `storage.OpenWithOptions` with group commit and
`Apply`, `OmitHistory` off and on. `flat-mock` is bbolt with the four flat
buckets and binary values of [ixr1.md](../protocol/ixr1.md), data path only
(`compare/flat_test.go`): a floor for that design, not a store.

| | bbolt today | no-history | flat-mock | zonelog | target |
| --- | ---: | ---: | ---: | ---: | --- |
| inserts/s, vegetation, 256 callers | 4 319 | 7 290 | 4 974 | **54 074** | ≥ 20 000 |
| inserts/s, DVF, 256 callers | 5 729 | 8 028 | 5 192 | **61 222** | |
| inserts/s, 20–60 KB payloads | 1 641 | **4 376** | 1 745 | 2 134 | |
| inserts/s, one call of 256 | – | – | – | 86 860 | |
| inserts/s, one by one (fsync each) | 262 | 270 | 300 | **6 261** | |
| disk, all records, MB | 5 134 | 3 299 | 1 970 | **1 222** | |
| disk / raw, all records | 4.55 | 2.92 | 1.75 | **1.08** | ≤ 1.5 |
| vegetation: B/record (× raw) | 2 754 (8.1) | 1 942 (5.7) | 1 012 (3.0) | **352 (1.04)** | ≤ 1.5 |
| large: B/record (× raw) | 90 050 (2.3) | 46 673 (1.2) | 48 642 (1.2) | **40 104 (1.00)** | ≤ 1.5 |
| DVF: B/record (× raw) | 1 974 (26.7) | 1 543 (20.8) | 665 (9.0) | **87 (1.18)** | ≤ 1.5 |
| RSS after load, MB | 2 249 | 2 530 | 1 853 | **244** | ≤ 256 |
| RSS peak, MB | 2 708 | 2 530 | 1 854 | **257** | ≤ 256 |
| open after kill | **2 ms** | 2 ms | 2 ms | 803 ms | |
| open after kill, s per GB | 0.0005 | 0.0007 | 0.001 | 0.66 | < 2 |
| CPU over 60 s idle, ms | 0.5 | 0.2 | 0.7 | 0.4 | 0 |
| children sums, zone depth 0, p50 / p99 ms | 18 371 | 12 697 | 117 / 142 | **0.07 / 0.15** | < 1 |
| children sums, zone depth 1, p50 / p99 ms | 217 / 286 | 195 / 244 | 1.8 / 5.9 | **0.06 / 0.23** | < 1 |
| children sums, zone depth 2, p50 / p99 ms | 2.9 / 4.8 | 3.0 / 7.6 | 0.03 / 0.10 | 0.03 / 0.11 | < 1 |
| children sums, zone depth 3, p50 / p99 ms | 0.06 / 0.20 | 0.06 / 0.16 | 0.002 / 0.011 | 0.01 / 0.02 | < 1 |
| children sums, zone depth 4, p50 / p99 ms | 0.02 / 0.06 | 0.02 / 0.05 | 0.001 / 0.003 | 0.006 / 0.02 | < 1 |
| one zone, 64 records, p50 / p99 ms | 2.1 / 4.2 | 2.2 / 5.6 | 0.004 / 0.02 | 0.02 / 0.06 | |

How to read it:

- Per-dataset bytes come from loading that dataset alone at a fifth of the
  size. For zonelog they are the segments; the log adds 64 to 84 MB whatever
  the data (it is inside the 1 222 MB and the 1.08).
- Children sums on bbolt are a storage scan (`CausalInventoryPage`, metrics
  only), the path of a relay or of `refresh=true`. A node answers `/sets`
  from its in-memory summary instead; that tree is the memory and the
  background work this note wants to remove. The root row has one sample for
  the two bbolt stores.
- RSS: every process ran with `GOMEMLIMIT=256MiB`. zonelog's memory is Go
  heap, so the limit holds it (memtable 32 MB, page cache 64 MB, retry
  window, index). bbolt's is the mapped file: the kernel can take it back,
  but it is what the user saw as memory and swap.
- Idle CPU is the Go runtime in every case. `internal/storage` has no
  background loop of its own; the node's loops are another lane's work.
- zonelog opens slower by a constant: it reads the retained log (up to 84 MB)
  and rebuilds the memtable. bbolt opens a mapped file.

With three times the records (4.56 M, 3.5 GB on disk) zonelog keeps the same
shape: RSS 239 MB after load and 257 MB at peak, 46 500 inserts/s, children
sums p99 ≤ 0.18 ms, open after kill 0.7 s, disk 1.04 × raw.

Package benchmarks (`go test -bench . ./internal/zonelog`): 119 000 inserts/s
in batches of 256 and 4 900/s one by one, both with fsync; a zone scan of 64
records 7 µs.

## Crash safety

- `TestTornLogKeepsAcknowledgedBatches`: the log cut at 40 random bytes, half
  of them with garbage after the cut. Every reopen holds a whole number of
  batches, all those acknowledged before the cut, equal to a brute-force
  model (records, scans and zone sums).
- `TestKillDuringWritesKeepsAcknowledgedBatches`: a writer process with real
  fsync is killed (SIGKILL) at 12 random moments, during appends, flushes and
  merges; same check after each kill.
- `TestRandomMutationsMatchModel`: 6 000 batches of inserts, replaces,
  deletes and re-inserts across flushes, merges and reopen.

Not tested: power loss. SIGKILL keeps what the kernel already holds, so these
tests check the order of writes and the torn tail, not that every needed
fsync is there. Flipped bits inside the log are detected (CRC) and end the
log at that frame; there is no repair.

## What the authority and handoff layers need

| Need | zonelog | State |
| --- | --- | --- |
| Snapshot of a zone at a seq | `Export(collection, zone, dir)`: the records and tombstones of the range as one segment, and the seq it is exact at | built, `TestExportIngestAndReplay` |
| Replay from a seq | `Since(collection, zone, seq, visit)`: the log after that seq, filtered to the range; reports when the log no longer reaches back, and the caller exports again | built, same test |
| Staged install of a received zone | the exported files on the receiver's disk are the staged copy: no reader sees them | built |
| Atomic cut | `Ingest` rewrites the segment under local collection numbers and names it in the manifest: one rename | built |
| Mirror of writes during the copy | `Apply` of the `Since` batch on the receiver; request ids travel with it | built |
| Authority and fence checked with the write | the check must run inside `Apply`, under the store lock | **not built**: a callback, about 20 lines |
| Control state (causal state, fences, transfer intents) committed with data | records of a reserved collection in the same frame: a frame is atomic | possible today, not wrapped |
| Seal of a zone (`ZoneSeal`) | hash the rows while `Export` writes them, in key order | not built, about 30 lines |
| Collect a transferred zone (`CollectTransferred`) | a dropped range in the manifest, applied by reads and by the next merge | **not built**, about 60 lines |
| Contiguous per-zone sequence (`ErrSequence` in `mirrorZone`) | **does not map.** zonelog has one seq per store; a zone's mutations are a subsequence with gaps. The receiver can check order, not completeness. Completeness has to come from the seal after the final replay, or from a per-zone count carried by `Since` | to decide |
| Receipts certified in the seal and moved with the zone | **does not map as is.** Receipts are the log window, not zone state. The retry rule becomes RETRY-1 of ixr1.md with its open point: a blind late retry of an old value over a newer one is applied unless the write carries the seq it read | to decide |

## Invariants

Rows of [verification.md](../protocol/verification.md) that storage carries:

| ID | What changes | What must be shown again |
| --- | --- | --- |
| AUTH-1, AUTH-4 | durable cut is a synced frame, not a Bolt transaction | the six disk cuts of `TestCausalCrashCutsPreserveSingleWriterAndAcknowledgedRows` on zonelog; the torn-log and kill tests are the storage half |
| REC-1 | storage id and format marker move to the manifest | wrong-disk and wrong-format refusal (not built) |
| HND-2 | snapshot = segment, replay = log tail, bounded by the retained log | writes during copy, lost install ACK, restage when `Since` reports a gap |
| ZONE-1, MIG-1, GC-1 | fence inside `Apply`; collection is a dropped range | per-zone ACK exclusion; a late GC does not drop returned data |
| AGG-1 | sums of owned zones are read from rows; no fold, no sequence reconciliation | `count = Σ weight`; replace and delete subtract (model test does this for one disk); remote contributions unchanged |
| ID-1, ZONE-ID-1 | location bits and depth are the disk key | a parent and its first child stay distinct (`TestZoneRangeBounds`) |
| RETRY-1 (new) | window of request ids plus equality with the stored record | same id and bytes return the first result, across restart and handoff; the late-retry rule above |
| WIRE-1 | none. A page already holds keys, counts and one column per metric: an IXB2 block can be filled from `Children` | – |

## Migration

| Step | What | Size |
| --- | --- | --- |
| 1 | Interface. Name what `mesh` and `indexus` call on `*storage.Store` for records (`Apply`, snapshot, inventory page, mutations, stage, install: 23 methods, about 50 call sites) as one interface in `internal/storage`; bbolt stays the only implementation | about 300 lines moved, no behaviour change |
| 2 | Finish zonelog behind it: authority callback, dropped ranges, seal, storage id and format in the manifest, control state as reserved records, usage from `Stats` | about 400 lines and their tests |
| 3 | Dual-run. A flag makes a node write to both and compare every read and every seal (`INDEXUS_LONG` suites and the local three-node mesh); bbolt answers | about 200 lines, temporary |
| 4 | Cut. New nodes start on zonelog; an existing node is rebuilt through the offline export or rejoins through the normal handoff, which carries records as values. Wire format unchanged | `offline_export.go` gains a writer, about 100 lines |
| 5 | Delete. The record half of `internal/storage` (apply, batches, zone tables, history, receipts, staging rows, usage, planning counters, inventory pages: about 2 300 of 5 080 lines) and the bbolt dependency once control state has moved | −2 300 lines |
| 6 | Then, separately: serve owned zones from `Children` and remove the fold and repair paths of the summary (`indexus/summary*.go`, 1 370 lines; the remote contributions stay) | to size after step 4 |

Steps 1 to 3 change nothing a user can see and can stop at any point.

## Risks and limits

- **A new engine.** bbolt's crash behaviour has years of use behind it;
  zonelog has the few tests above. Step 3 is there to buy that trust, and power-loss
  testing (a fault-injecting file layer) should come before step 4.
- **Large payloads are rewritten by merges.** Each record is rewritten about
  log4(data / memtable) times: fine for 200 B, the reason for 2 100/s on
  20 to 60 KB payloads. If such payloads are common, they need a blob file
  that merges reference instead of copy (about 100 lines).
- **One background worker.** A long merge delays the next flush, and writers
  wait once two memtables are full. Not measured as latency here.
- **Memory grows slowly with data.** Index and filters cost about 2 B per
  record in RAM (3 MB at 1.5 M, 10 MB at 4.6 M): inside a 256 MB cap up to
  about 50 M records per node. Beyond that they must be read through the
  page cache too.
- **Reads see a write a few ms before its fsync.** The row enters the
  memtable, then the frame is synced, then the caller is acknowledged. A
  crash in between loses a row that a concurrent reader may have seen. bbolt
  does not do this. Closing it means hiding rows above the synced seq.
- **Tombstones end at the oldest segment.** After that, a retry of an old
  insert from beyond the window writes the record again (RETRY-1).
- **Merges need free disk**: up to the size of the segments being merged.
- **Size.** 1 940 lines without tests, against an aim of 800. The log and
  recovery are 250, segments 570, merges and flush 200, the handoff calls
  150.
- **Not built**: see the two tables above; also deletes of a whole
  collection, any tool to inspect a segment, and metrics.

## Open questions

1. Retry window: 64 MB of log and 262 144 request ids are arbitrary. Is "a
   retry within the last N writes or of identical bytes" acceptable, or must
   a retry hold for days (then receipts need their own small file)?
2. Is a dirty read of a few ms acceptable for `/sets`, or must reads wait for
   the fsync?
3. How large do payloads get in real collections? Above a few KB the blob
   file is worth building before the cut.
4. Per-zone contiguous sequences are part of HND-2 today. Is a seal after the
   final replay enough to prove a mirror complete?
5. One zonelog per node, or one per vnode as with today's database files?
