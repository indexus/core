# Bulk ingest: prepared batches in one cut

2026-11-14. A node installs a prepared batch of records without writing them
one by one: one pass over the batch, one zonelog segment, one receipt. Needs
`storage.engine: "zonelog"` (the default for a new node). The batch is the
preparation pipeline's: IXP1 parts and a manifest, written by `tools/prep`
or `localdata -stage` ([../ingest/pipeline.md](../ingest/pipeline.md),
section 5; code `internal/prep`, merged from `design/batch-ingest`).

## The batch, as the node takes it

A directory: `manifest.json` (`indexus-prep-v1`), `part-NNNNN.ixp` (records
sorted by key in column blocks, each with a CRC-32), optional `zones.ixp`
(the sums of the zones above the records). Over HTTP the same files as a tar
stream: the manifest first, then the parts in manifest order, then
`zones.ixp`. The node reads the batch with `prep.Each`, which checks every
part's SHA-256, block CRC, index and footer, key order within and across
parts, and the record count. On top of that the node checks:

- **One collection, one zone.** The batch's zone is the deepest zone holding
  its first and last record (their common location prefix; `@` for a whole
  collection). Every record is at or below it by key order.
- **Weighted rows.** A row's weight is the number of items it stands for
  (0 means 1; finite, not negative). It is kept on the record (`Weight`,
  omitted when 1) and counted in the zone sums and `/sets` as that many
  items; metrics are summed as given. Ordinary writes take the same field.
  At most 64 metrics, finite values, payloads that are JSON (made canonical,
  compact and HTML escaped, as a write stores them).
- **zones.ixp**, when there is one: its SHA-256, and that its rows at its
  shallowest depth (the root, from `localdata -stage`) equal the sums of the
  records, to a relative 1e-9.
- **Batch key** = SHA-256 of format, collection, metric count and the parts'
  SHA-256 (16 bytes, hex): the same parts are the same batch, whatever made
  them. The manifest's `id` (a hash of the inputs) is kept beside it.

Where this differs from section 5.5 of pipeline.md: the node does not forward
runs it does not hold (the tool splits a batch by owner, below; a node
refuses the rest); fresh mode wants the batch's zone empty, not only the key
interval of the batch; replace retracts and deletes the old records in the
segment itself, so the cut is still one manifest rename (no `Drop` first);
rows get no request hash, which would cost a SHA-256 per record; `zones.ixp`
is checked before the cut, against the records, not after it against
`Children`.

## What the node does

`POST /bulk[?replace=1]`, body the tar stream, `Authorization: Bearer` with
the `write` scope, like `/item`. There is no forwarding: a node takes the
zones it holds.

1. **Spool.** The tar is read into `<storage>.causal.db.bulk-*` beside the
   store. After the manifest, a batch already installed is answered at once
   (`"Already": true`) without reading the rest. Open removes spools a crash
   left.
2. **Quiet check.** Refused (503) while a handoff, a move or a cold fold is in
   progress: those copy zones by their sequence and history, and a batch has
   neither.
3. **One pass under the write lock.** Writes, fences and handoff transitions
   wait (they take the same lock); reads go on. The pass reads every part
   (the checks above) and the writable authority of this disk for each zone a
   record is in, against the causal state, which cannot change meanwhile. It
   streams the rows into one zonelog segment (`zonelog.BeginBulk`,
   `AddHead`: an IXP1 head is the zonelog key without its collection
   number). At the end: the zone sums and the capacity.
4. **The cut.** The segment is synced, then named by a manifest rename. The
   batch's receipt is a row of the same segment (collection
   `zonelog.Control`, id `bulk/<batch>`). Then bbolt records the receipt and
   the usage. A crash between the two is finished by Open
   (`reconcileBulk`): it finds the zonelog receipt and recounts the rows.
5. **Summaries.** The node rebuilds its summaries once from the disk (the
   forced inventory fold). Each boundary below a remote parent is queued
   once and goes with the next flush, in batched contributions (paged polls
   take them in pages of 8 192). Cached `/sets` reads of the collection are
   dropped. The answer comes after this: the batch is queryable when the call
   returns.

Without `replace` the zone must hold no record on this node (409 otherwise);
with `replace` the segment retracts every record of the zone this node holds
and deletes those the batch does not write again: afterwards the zone is the
batch. Records outside the zone are untouched.

**History, receipts, sequences.** A batch writes no history, no per-record
receipt and no zone sequence: its zones have sequence 0 until a write. A later
write over a bulk record is an ordinary write (its zone's history starts
there). A handoff carries bulk zones in its frozen snapshot, which holds every
record; the mirror has nothing to replay below sequence 0. Retrying a batch is
recognised by its content, for ever (bbolt keeps the receipt).

**Answers.** 200 with the receipt (`Batch`, `Source`, `Zone`, `Records`,
`Zones`, `Replaced`, `Bytes`, `Already`); 400 invalid batch; 409 overlap; 421
a zone held elsewhere or frozen; 501 a bbolt node; 503 busy (retry); 507
capacity. A stream may name only the files of its manifest, by base name.

## The tool

```sh
localdata -bulk PATH -write ENDPOINTS -issuer ISSUER [-replace]
localdata -stage DIR -records FILE.ndjson
```

`PATH` is a batch directory, a directory of them, or an NDJSON file that is
staged first (one IXP1 batch per collection, zone `@`, parts cut at depth-2
zones, `zones.ixp` for depths 0 to 2, the last version of a key kept, held in
memory: `tools/prep` is for large inputs). With several endpoints each batch
is split by the XOR owner of its zones (names read from `/ping`), one batch
per node; a node that does not hold its part refuses it.

## Measured

`scripts/bulkbench.sh` on this container: 2 vCPU Xeon 2.1 GHz, 8 GB, ext4 on
a virtual disk, real fsync; the node as `explore.sh` starts it
(`GOMAXPROCS=4 GOMEMLIMIT=1024MiB`, `omit_history`). Records as the zonelog
benchmark makes them: vegetation is one record per depth-5 zone, 13 metrics,
a 200-byte JSON payload; large is 20 to 60 KB of payload. Raw bytes as in
zonelog.md (IXR1 value plus flat key): 340 B and 40 081 B per record. The
IXP1 batches are 385.9 MB (1.01 × raw) and 802.3 MB.

| | `localdata -write` (today) | bulk, end to end | bulk, storage cut alone |
| --- | ---: | ---: | ---: |
| vegetation, records/s | 2 681 to 3 339 (20 000-record sample, three runs) | **139 656** | **277 048** |
| vegetation, MB/s of batch | – | 48.0 | 95.3 |
| 1.12 M vegetation, time to queryable | about 6 min (extrapolated) | **8.0 s** | – |
| large (802 MB): records/s · MB/s | – | 2 768 · 111 | 3 546 · 142 |
| disk / raw, vegetation (record files · whole node) | 5.98 (whole node, 20 000 records) | **1.095** · 1.139 | – |
| disk / raw, large (record files · whole node) | – | **1.001** · 1.022 | – |
| RSS peak, vegetation | 88 MB (20 000 records) | **1 026 MB** | 91 MB |
| RSS peak, large | – | 221 MB | 264 MB |

How to read it:

- End to end is `localdata -bulk` on a staged batch until the answer: tar over
  HTTP, spool, pass, cut, summary fold. For 1.12 M records: 4.2 s of upload,
  spool, pass and cut, 3.0 s of fold (`TestBulkNodeCost`), the rest client
  and HTTP. The storage cut alone is `TestBulkIngestCost` (the batch already
  on disk).
- The storage cut is above the 200 000/s target; end to end is not: the fold
  rebuilds every summary from the disk, and the spool writes the batch once
  more. `prep.Each` also reads each part twice (its hash, then its rows). For
  large payloads the batch is written twice (spool, then segment): 111 MB/s
  end to end is about half of what the disk takes.
- **RSS is over the ceiling** with vegetation, and it is not the ingest: the
  summary radix keeps one node per zone with records, 630 MB of live heap
  for the 1.40 M summary zones of 1.12 M one-record zones (449 B each), and
  the GC lets the heap reach the 1 GiB limit. An import record by record
  builds the same tree. The ingest alone peaks at 91 MB. The fix is step 6 of
  the migration (zonelog.md): answer owned zones from `Children` instead of
  keeping them. With large payloads the peak is an IXP1 block, read whole (up
  to 64 MB of payloads per block, `prep.maxBlock`).
- The first run (a format of this branch before IXP1, before three fixes) did
  68 600 records/s end to end and 160 000/s for the cut: `tree.Base.IndexOf`
  scanned the alphabet for every character (now a table), `Authority.Grant`
  hashed the genesis for every zone checked (the replica keeps its token),
  and every row's size was its JSON, formatting each float (zonelog rows now
  count what zonelog stores).
- Staging from NDJSON with `localdata -stage` took 9.0 s (vegetation) and
  6.3 s (large); that is the pipeline's work, not the node's.
- `-write` runs at about 3 000/s here against about 1 000/s reported on the
  launcher: this sample is 20 000 records into an empty node.

## For the launcher (`scripts/local/explore.sh`)

In `import_file`, replace the record-by-record import

```sh
"$BIN/localdata" -write "$ENDPOINTS" -issuer "$ISSUER" -records "$file" -concurrency 32
```

by

```sh
"$BIN/localdata" -bulk "$file" -write "$ENDPOINTS" -issuer "$ISSUER"
```

(or `-bulk` on a `tools/prep` batch directory). A node created before the
engine switch is bbolt and answers 501: start it again from an empty data
directory, or keep `-write` for it. Re-running is safe: a batch already
installed is answered from its manifest. To load a collection again with
other records, pass `-replace`.

## Not done

- No streaming without a spool: the parts are checked by their hash before
  their rows are read. Checking each block's CRC as it streams would save one
  write and one read of the batch.
- The fold rebuilds all summaries; a batch into an empty zone could set its
  zones from the batch instead. Both are bounded by the summary radix (above).
- The payloads of a part could become a segment's payload file instead of
  being copied, for payload-heavy batches.
- No request hash per row (pipeline.md 5.5.3): a later HTTP write of the
  same record is an ordinary write (same bytes in zonelog, a new sequence in
  bbolt).
- Records carry no weight yet: weighted (pre-aggregated) rows are refused.
- Splitting by owner reads names from `/ping` and the XOR rule; a node whose
  zones moved by a handoff refuses the part (421) and the tool stops.
