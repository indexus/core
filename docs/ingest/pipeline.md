# Batch ingest: `prep`, then hand the node sorted parts

Status: **draft of 2026-11-14**, branch `design/batch-ingest`. The file format
(section 5) is written first so the node side (`feat/bulk-ingest`) can start
from it; the analysis, the measures and the vegetation run follow in later
commits of this page.

## In one paragraph

Today a collection reaches a node one HTTP write per record (`localdata
-write`, about 1 000 records/s: 18 minutes for the 1.12 M vegetation voxels).
Everything the node does with those writes (sort the keys, add the sums,
write sorted pages) can be done once, offline, in bulk, by the publisher.
`prep` reads a source in chunks, computes each item's key (quantise, then
interleave the bits of the Space), sorts by key, adds the sums of each leaf
record, gathers its payload, and writes **parts**: files of records already
in the store's key order, with checksums and a manifest. The node then
installs a part as a segment in one pass, without a memtable, a log replay
or a merge.

## 5. The file the node ingests (IXP1)

### 5.1 A batch is a directory

```text
<batch>/manifest.json
<batch>/part-00000.ixp      records, sorted
<batch>/part-00001.ixp      ...
<batch>/zones.ixp           optional: the sums of every zone above the records
```

One batch = one collection. The directory name is the batch id (below). A
node ingests a batch whole or not at all: parts first, then one manifest
change (zonelog: one manifest rename) makes all of them visible.

### 5.2 manifest.json

```json
{
  "format": "indexus-prep-v1",
  "collection": "AngVegetation001",
  "metrics": 13,
  "metricNames": ["n", "sum_x", "..."],
  "records": 1118728,
  "payloadBytes": 341000000,
  "recordDepths": [5, 5],
  "splitDepth": 2,
  "parts": [
    {"file": "part-00000.ixp", "records": 81234, "bytes": 31000000,
     "first": "K3gUW/v", "last": "K3zzz/v", "sha256": "..."}
  ],
  "zones": {"file": "zones.ixp", "depths": [0, 4], "records": 23456, "sha256": "..."},
  "inputs": {"tool": "prep vegetation 1", "sources": {"<path>": "<sha256>"}, "options": {}},
  "id": "<hex sha256 of the canonical JSON of inputs>"
}
```

- `id` is a content address of what went in (tool and version, input file
  hashes, options). The same inputs give the same `id` and the same bytes in
  every part (no time, no host, no random order anywhere), so a batch that is
  run again is recognised and skipped, and a node that already holds a batch
  `id` can refuse it as a no-op.
- `first` and `last` are `location/id` of the first and last record of the
  part.
- `splitDepth`: no part straddles a zone of that depth. A part holds one or
  more consecutive zones of `splitDepth` (grouped up to about 64 MB). With
  2 characters (4 096 zones) a node with a few vnodes gets whole parts; any
  finer owner range is cut inside a part (5.5).

### 5.3 A part file

Little-endian. A part is a header, blocks of up to 65 536 rows, an index of
the blocks and a footer. Within a block, columns follow each other, each
aligned to 8 bytes, the same columns a zonelog page has (minus seq and
request, which the node assigns).

```text
header  16 B   "IXP1" | u16 version = 1 | u16 m metrics | u32 flags (bit 0: rows carry payloads) | u32 0

block          u32 n rows | u32 id bytes | u64 payload bytes          16 B
               [n][13]u8   head: location bits (12 B, left aligned, as zonelog key bytes 2..13) | depth (1 B)
               pad to 8
               [n]u32      id end (exclusive, cumulative over the block)
               pad to 8
               [n]u64      payload end (exclusive, cumulative), only if flags bit 0
               [n]f64      weight (1 for a plain record, IXR1)
               [m][n]f64   metrics, one column per metric
               id bytes, pad to 8
               payload bytes, pad to 8
               u32 CRC-32 (IEEE, as zlib) of the block from its first byte | u32 0

index          per block: head of its first row (13 B) | 3 × 0 | u64 offset | u32 bytes | u32 rows   (32 B)
footer  32 B   u64 index offset | u64 total rows | u32 blocks | u32 CRC-32 of the index | "IXP1" | u32 0
```

CRC-32 rather than zonelog's CRC-32C: every producer has it at C speed
(Python `zlib.crc32`, Go `crc32.ChecksumIEEE`, a 1 KB table in Swift).

Rules a reader checks, and refuses the part when one fails:

1. Rows are **strictly increasing** by `(head, id)` compared as bytes, within
   a block, across the blocks of a part and across the parts in manifest
   order. This is the zonelog key order without the 2-byte collection
   number: `collection | location bits | depth | id`. No duplicate key.
2. Location bits are the 6-bit alphabet values of the location characters,
   most significant first (`decodeFixed` in sdk-js, `BASE64.Decode` in Go);
   bits past `6 × depth` are zero. Depth is 1 to 16 (0 is the root).
3. Every metric value is finite. `m` is the same for every row of a batch
   (the manifest's `metrics`).
4. Block CRCs, the index CRC, the footer magic and the manifest's `sha256`
   and `records` match.

Why columns and not the NDJSON line: a 13-metric vegetation record is
13 × 8 B of sums, 13 B of head and its payload; the NDJSON line is 713 B of
text with base64. The parts of the vegetation collection are about half
the NDJSON, and a reader needs no JSON parser and no base64.

### 5.4 zones.ixp

Same file format, one row per zone that has records below it, for every
depth in `zones.depths`. The row's head is the zone (location bits and
depth), its id is empty, its `weight` is the sum of the weights below, and
its metrics are `m + 1` columns: column 0 is the number of records below,
columns 1..m the sums of the records' metrics. The sum of a zone includes
records at the zone's own location and every location under it, as zonelog's
`zoneRange` does.

A node does not need it: zonelog reads zone sums from its page index. It is
the check after an install (`Children(zone)` must equal these rows up to
float addition order) and a ready summary for a node that keeps sums in
memory.

### 5.5 What the node does with a batch

1. Read the manifest, refuse an unknown `format`, check every `sha256`.
2. For every row, the owner is the vnode closest to
   `ZoneKeyID(collection, location)` in the node's view. Rows are sorted by
   location bits, so the owners come in runs; a run that belongs to another
   node is forwarded as a byte range (or the part is sent whole when one
   owner holds it). Records of a depth `d` have ids whose first `6d` bits
   are their location bits: an owner boundary inside a part is one binary
   search on the heads.
3. For its own runs, write the rows into one new segment in order (zonelog
   `segWriter.add` takes rows in key order): key = collection number | head
   | id, weight, metrics, payload into the segment's payload file, seq from
   one contiguous range reserved for the batch, request hash computed as
   `localdata` computes its request id (so a later HTTP write of the same
   record is a retry and a no-op).
4. Install the segment with one manifest change (like `Ingest`), then
   compare `Children` of a few zones with `zones.ixp`.

Two modes. **fresh**: the key range of the batch must hold no live record of
the collection, the node refuses otherwise; this is the import of a new
collection or version (section 4.3 of `experiences/docs/collections.md`:
a new version is a new collection). **replace**: the node drops the
collection's range first (zonelog `Drop`), then installs. Mixing a batch with
live records of the same keys is not a bulk path: it is `Apply`.

### 5.6 Converting both ways

`go run ./tools/prep ndjson <in.ndjson> <batch dir>` turns any NDJSON of
today's builders (the `localdata -write` input) into a batch, and
`go run ./tools/prep cat <batch dir>` writes it back as NDJSON in key order,
so every builder can use the bulk path now, and every GPU output can be
compared record by record with the NDJSON of today.
