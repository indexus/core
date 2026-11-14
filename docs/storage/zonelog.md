# zonelog: the node's store

`internal/zonelog` is the only storage engine of the node. A store is one
zonelog directory, `<path>.records`: record rows and the control state
(meta, authority and fences, zone sequences, receipts, history, staging,
counters, as rows of the reserved collection `zonelog.Control`) commit
together, one frame and one fsync per write group. Zone sums are
compensated (Neumaier pairs, format `zonelog-2`), payload files are
compressed, and a record carries up to 128 metrics
(`storage.MaxMetrics`). Bulk batches are installed as segments
([bulk.md](bulk.md)). Control rows are paths (`internal/storage/tx.go`):
the bucket names bbolt kept a row in and its key, escaped.

No earlier format is read. Nothing ran in production before zonelog, so
there is no migration: a file at the store's path (a store of the former
bbolt engine) fails the open with a message, a segment whose footer is not
"ZLS3" fails it too, and the node module requires no module outside the
standard library (`go.mod` has no `require`; the HTTP/3 edge is the
separate `gateway/` module).

This page says what the engine is, what it measured when it replaced bbolt
(2026-11-14), and its limits. The executed plan of that change is in
[../archive/storage-interface-plan.md](../archive/storage-interface-plan.md).

## Above a ceiling

- **Code size.** 2 442 lines without tests (2 024 of code), against an aim
  of 1 600. Where they go is in the last section.
- **Disk under overwrites.** Records that are only inserted take 1.01 to
  1.23 times their raw bytes. Records that are replaced often take more
  between merges: 1.5 times the live bytes with 3 KB payloads each replaced
  20 times, and 2.1 times with 300 B payloads, where the receipts of the
  replaced writes (about 35 B each, kept 24 hours) weigh as much as the
  rest. Measured in a small test (400 records), not in the benchmark.

Everything else measured is under its ceiling (table below).

## Design

```text
log        files of frames. A frame is one batch of mutations:
           u32 bytes | u32 CRC-32C | first seq | seqs | count | (request hash, key, IXR1 value)...
           whole or absent after a crash. One fsync covers every frame
           appended while the previous fsync ran.
memtable   a skiplist of the rows not yet in a segment. A row is visible to
           readers only once its frame is synced.
segments   immutable NNN.seg, sorted by key: pages of 64 to 256 rows as
           columns (key heads, flags, seq, request hash, weight, one column
           per metric, ids), then the page index and a filter of the keys.
payloads   NNN.val, written with segment NNN. A merge copies payloads under
           4 KB into its own file and keeps pointing at the larger ones.
           A segment ends with its tail (page index with sums, filter,
           payload files, counts) in little-endian binary, footer "ZLS3".
manifest   format, identity of the disk, segments, collections. Replaced by
           rename, then a directory sync.
```

**Key.** `collection number (2 B) | location bits (12 B) | depth (1 B) | id`.
Sorted as bytes, everything at or below a zone is one range, and a zone and
its first child (same bits) are kept apart by the depth byte (ZONE-ID-1).
One store per node; a vnode is a set of key ranges in it.

**Write.** `Apply(batch, check)`. Under the write lock: `check` reads the
caller's control records and may refuse (fence, authority); each mutation is
compared with the stored version of its key (retry, conflict, expected seq);
the rows go to the memtable and the frame to the log. Then one fsync, shared
with the other callers, and only then do readers see the rows and the caller
its acknowledgement. Control state is a record of the reserved collection
`zonelog.Control` in the same frame as the data: one atomic cut.

**Background.** A full memtable becomes a segment; four neighbouring
segments of one size class merge; all merge when replaced versions and
tombstones outnumber half the live records; a segment that points into a
payload file more than a third dead is rewritten to copy out of it. A writer
waits when the previous memtable is still being written. No timer and no
goroutine exist while nothing is written.

**Retries (RETRY-1).** A row carries the hash of the request that wrote it,
so a retry is recognised for as long as that row stands, on any disk it
moves to. When another request replaces the row, the old request gets a
receipt row, kept for the last 262 144 writes or 24 hours, whichever reaches
further back. Equal bytes are always a no-op. A write may name the seq of
the record it read (`IfSeq`); it is refused when the record has moved on.
There is no receipt per insert and no table in memory: an import pays
nothing for retries.

**Zone sums are read, not maintained.** Every row adds to the sums of its
range. A write over a live version that sits in an older segment also stores
a *retraction* row (the old weight and metrics negated, tagged with the seq
of the version it cancels), so the sum of a range is the plain sum of its
rows in every segment and the memtable. A merge drops a retraction together
with the version it cancels. The index keeps the sums of each page, and of
each run of 64 pages; a page ends early where keys cross a zone boundary, so
the children of a large zone start on page boundaries. `Children(zone)` is
65 neighbouring ranges, answered from the index plus at most a few pages.
It also gives the key rule of query.md: for each child, the one location
that holds all its records, or none when they are at several. That is read
from the first and last key of the range, which are in the index too.

**Memory.** One number, `MemoryBytes` (256 MB): a sixteenth for each of the
two memtables, an eighth for the page cache and the indexes together. About
a quarter is alive; the rest is for what is in flight and for the garbage
collector. No `GOMEMLIMIT` is needed to stay under it.

**Can this replace the summary radix and the pushes?** For zones whose
records are on this disk, yes: count, weight, metric sums and the key of
every child come from the store, exact after every acknowledged write, with
nothing to fold, repair or rebuild at startup. Contributions of children
held by another vnode stay as they are.

## Measured

`scripts/research/storebench.sh`, all four stores run again on 2026-11-14 with the
finished store. Same generated records for every store, one process per
store, real fsync, no `GOMEMLIMIT`; 2 vCPU Xeon 2.1 GHz, 8 GB, ext4 on a
virtual disk. 1 000 000 vegetation records (depth-5 locations, 13 metrics,
200 B payload), 20 000 with 20 to 60 KB payloads, 500 000 DVF-like (depth
16, clustered, 5 metrics, no payload). Raw record = IXR1 value plus flat
key: 339 B, 39 907 B and 74 B.

`bbolt` and `no-history` are `storage.OpenWithOptions` with group commit and
`Apply`, `OmitHistory` off and on, measured while storage still ran on bbolt
(today `-store storage` and `storage-nohistory` run it on zonelog).
`flat-mock` is bbolt with the four flat buckets and binary values of
[ixr1.md](../protocol/ixr1.md), data path only: a floor for that design, not
a store. Its code (`compare/flat_test.go`) left with bbolt; it is at commit
74937c0.

| | bbolt today | no-history | flat-mock | zonelog | zonelog before step 2 | ceiling |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| inserts/s, vegetation, 256 callers | 5 551 | 8 348 | 6 914 | **73 764** | 54 074 | ≥ 20 000 |
| inserts/s, DVF, 256 callers | 6 284 | 8 492 | 8 246 | **80 308** | 61 222 | |
| inserts/s, 20–60 KB payloads | 2 003 | 4 534 | 2 409 | **4 817** | 2 134 | |
| inserts/s, one call of 256 | – | – | – | 151 527 | 86 860 | ≥ 20 000 |
| inserts/s, one by one (fsync each) | 284 | 285 | 336 | **6 038** | 6 261 | |
| disk, all records, MB | 5 147 | 3 309 | 1 976 | **1 233** | 1 222 | |
| disk / raw, all records | 4.56 | 2.93 | 1.75 | **1.09** | 1.08 | ≤ 1.5 |
| vegetation: B/record (× raw) | 2 799 (8.3) | 1 945 (5.7) | 1 011 (3.0) | **371 (1.09)** | 352 (1.04) | ≤ 1.5 |
| large: B/record (× raw) | 86 393 (2.2) | 47 598 (1.2) | 48 396 (1.2) | **40 125 (1.01)** | 40 104 (1.00) | ≤ 1.5 |
| DVF: B/record (× raw) | 2 035 (27.5) | 1 579 (21.3) | 665 (9.0) | **91 (1.23)** | 87 (1.18) | ≤ 1.5 |
| RSS after load, MB | 3 557 | 2 526 | 1 852 | **92** | 244 | ≤ 256 |
| RSS peak, MB | 3 557 | 2 527 | 1 854 | **203** | 257 (411 without `GOMEMLIMIT`) | ≤ 256 |
| open after kill | **1 ms** | 2 ms | 1 ms | 139 ms | 803 ms | |
| open after kill, s per GB | 0.0003 | 0.0006 | 0.0007 | 0.11 | 0.66 | < 2 |
| CPU over 60 s idle, ms | 0.3 | 0.3 | 0.4 | 1.5 | 0.4 | < 2 % of a core |
| children sums, zone depth 0, p50 / p99 ms | 10 467 | 11 026 | 101 / 121 | **0.15 / 0.28** | 0.07 / 0.15 | < 1 |
| children sums, zone depth 1, p50 / p99 ms | 161 / 198 | 160 / 248 | 1.5 / 3.4 | **0.09 / 0.32** | 0.06 / 0.23 | < 1 |
| children sums, zone depth 2, p50 / p99 ms | 2.5 / 5.1 | 2.5 / 4.5 | 0.02 / 0.07 | 0.05 / 0.08 | 0.03 / 0.11 | < 1 |
| children sums, zone depth 3, p50 / p99 ms | 0.05 / 0.11 | 0.05 / 0.12 | 0.001 / 0.009 | 0.01 / 0.04 | 0.01 / 0.02 | < 1 |
| children sums, zone depth 4, p50 / p99 ms | 0.02 / 0.04 | 0.02 / 0.04 | 0.001 / 0.001 | 0.006 / 0.02 | 0.006 / 0.02 | < 1 |
| one zone, 64 records, p50 / p99 ms | 1.8 / 3.4 | 1.8 / 2.9 | 0.003 / 0.01 | 0.02 / 0.14 | 0.02 / 0.06 | |

How to read it:

- What step 2 changed in the numbers. Large payloads are written twice
  (log, payload file) and no longer by every merge: 2.3 times faster. A
  smaller memory share, no table of request ids and a cheaper tail made
  small records faster too. Each row holds 8 more bytes (the request hash):
  the ratios rose by 0.01 to 0.05. `Children` now also returns the
  one-location rule, and the page cache is half what it was: p50 up to
  twice the earlier figure, still under a third of the ceiling. Open no
  longer rebuilds a table of request ids from the log.
- Per-dataset bytes come from loading that dataset alone at a fifth of the
  size. For zonelog they are segments and payload files; the log adds 64 to
  85 MB whatever the data (it is inside the 1 233 MB and the 1.09).
- Children sums on bbolt are a storage scan (`CausalInventoryPage`, metrics
  only), the path of a relay or of `refresh=true`. A node answers `/sets`
  from its in-memory summary instead. One sample at the root for the two
  bbolt stores.
- bbolt's RSS is the mapped file: the kernel can take it back, but it is
  what the user saw as memory and swap. Run to run it moved between 2.2 and
  3.6 GB for the same data.
- Idle CPU is the Go runtime in every case: 1.5 ms in 60 s is 0.003 % of a
  core.
- bbolt's own figures moved by up to 30 % against the first run of this
  table (4 319 to 5 551 inserts/s on vegetation): one run each, on a shared
  virtual machine. The order of the stores did not change.

With three times the records (4.56 M, 3.6 GB on disk): RSS 83 MB after load
and 219 MB at peak, 64 000 inserts/s on vegetation and 5 200/s on large
payloads, children sums p99 ≤ 0.95 ms (the page cache is then 20 MB, the
indexes 12 MB), open after kill 0.18 s, disk 1.06 × raw.

Package benchmarks: `go test -bench . ./internal/zonelog`.

## Crash safety

Every file operation goes through an `FS`. The test one (`memfs_test.go`) is
a disk that loses power: a file keeps only what a sync made durable, plus,
at random, part of what was written since, ending in garbage; a creation, a
rename or a removal is undone unless the directory was synced after it.

- `TestPowerLossKeepsAcknowledgedBatches`: the power goes off at 60 random
  disk operations (append, flush, merge, manifest rename, log rotation,
  open), and twice more after each recovery. Every reopen holds a whole
  number of batches, all those acknowledged, equal to a brute-force model
  (records, scans, zone sums, one-location rule). Removing any one of four
  syncs from the code (log write, new log file, segment, manifest rename)
  makes it fail.
- `TestKillDuringWritesKeepsAcknowledgedBatches`: a writer process with real
  fsync, killed at 12 random moments.
- `TestTornLogKeepsAcknowledgedBatches`: the log cut at 40 random bytes.

Not covered: a disk whose fsync lies, bit rot in synced data (a page or a
frame with a bad CRC is an error, there is no repair), a full disk.

## What the authority and handoff layers need

| Need | zonelog | Test |
| --- | --- | --- |
| Authority and fence checked with the write | `check` of `Apply`, under the write lock | `TestCheckAndControlRecords` |
| Control state committed with data | records of `zonelog.Control` in the same frame; `IfSeq` makes a transition compare-and-set | same |
| Identity of the disk, format refusal | `ID()`, `Format` in the manifest | `TestIdentityAndFormat` |
| Snapshot of a zone | `Scan` in pages from `Seq()`; pages need not be one instant, the tail from that seq makes them so | `TestHandoffCopyMirrorSealIngestDrop` |
| Replay from a seq | `Since`: the zone's mutations in `(After, Through]`; false when the log (64 MB behind the segments) no longer reaches back, and the zone is copied again | same |
| Staged copy | a second store in its own directory: in no read and no sum of the node | same |
| Mirror, complete | `Mirror` applies a tail only if it starts where the last one ended, and records the new end in the same frame | same: a gap and a replay are refused |
| Seal | `Seal`: SHA-256 of the live records of the zone in key order, with their request hashes | same: a mirror that lost one mutation has another seal |
| Atomic install | `Ingest` writes one segment from the staged store; the manifest rename is the cut | same |
| Collect a transferred zone | `Drop`, in bounded steps | same |
| No dirty read | rows above the synced seq are skipped by every read | `TestWriteIsInvisibleUntilSynced` |

**HND-2: the choice.** A per-zone counter was not kept. With about one
record per zone it is one more row rewritten by every write, which is the
cost this store removes. The zone's sequence is derived from the log
instead: a tail is an interval of the store's seq, read from frames without
a hole, and the receiver accepts a tail only where the previous one ended.
Joined intervals are every mutation of the zone, once each. The seal after
the final tail is checked on top, before the install. invariants.md (HND-2)
says so, and the test proves both halves: the interval check alone misses a
mutation dropped inside a tail; the seal finds it.

What does not move with a zone: receipts of writes replaced before the
handoff, and tombstones (the seal and the copy are the live records). A
blind retry of such a write at the receiver is applied; a guarded one is
refused.

## Risks and limits

- **A young engine.** The disk model of the power-loss test is a model.
- **One background worker.** A long merge delays the next flush, and writers
  wait once two memtables are full. Throughput includes these waits; the
  latency of a single write during them was not measured.
- **Overwrites.** See the first section. A payload file is kept while a
  segment points at two thirds of it.
- **Open files.** One per payload file. With 40 KB payloads that is one per
  16 MB written: 6 000 for 100 GB. Above that they must be opened on demand.
- **Memory grows slowly with data.** Indexes and filters are about 2.7 B per
  record (12 MB at 4.6 M) and come out of the page cache's share: past about
  10 M records per node at 256 MB the cache is at its floor of 4 MB and
  reads slow down. `MemoryBytes` is the knob; reading the indexes through
  the cache is the fix.
- **Seqs are local to a disk.** A record gets a new seq when its zone moves,
  so an `IfSeq` read before a handoff is refused after it and the writer
  reads again.
- **Float sums.** A sum is exact in which rows it counts; adding the same
  float64 values in another order can differ in the last bit, as in query.md.
- **Merges need free disk**: up to the size of the segments being merged,
  without their large payloads.

## Where the lines go

| Part | Lines | What |
| --- | ---: | --- |
| `fs.go` | 93 | the file interface and its directory implementation (new: the power-loss test needs it) |
| `key.go` | 109 | location bits, keys, zone ranges |
| `record.go` | 182 | record, row, sums, IXR1 value |
| `memtable.go` | 127 | skiplist, versions readers may see |
| `segment.go` | 556 | page layout, page cache, index, filter, range sums, segment writer |
| `log.go` | 236 | frames, recovery, group commit and visibility, tails |
| `store.go` | 743 | open and manifest, payload files, retries and `Apply`, flush and merge, stats |
| `read.go` | 396 | get, scan, children and the one-location rule, seal, mirror, ingest, drop |

Step 2 took the package from 1 943 to 2 442 lines. By my estimate it added
about 650 (file layer 93, payload files 110, seal, mirror, ingest and drop
120, one-location rule 75, receipts and expected seq 70, visibility 40,
merge triggers and memory shares 45, identity and check 30, the rest in
small changes) and took out about 150 (the table of request ids, segment export, the index
encoding then done by `encoding/gob`, since replaced by an explicit binary tail, per-group sums). Getting to 1 600 would
mean giving up one of: the payload files (110), the one-location rule (75),
the file layer (93), the page-aligned and two-level sums (60), or moving the
handoff calls (`Mirror`, `Ingest`, `Drop`, `Seal`: 140) to `internal/storage`,
which moves lines and removes none.
