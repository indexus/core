# Four apps on one local Indexus node

From the core repository, restart the prepared services with:

```sh
python3 scripts/local/start_experiences.py
```

The launcher reuses its live processes and the durable database in
`.local/unified-experiences/backup.causal.db`. It refuses ports occupied by an
unrelated process. No production services are changed.

| App | URL |
| --- | --- |
| Weather | http://127.0.0.1:5174/ |
| Explore (unifié) | http://127.0.0.1:5174/explore.html?scene=anglet |
| Real Estate | http://127.0.0.1:5174/realestate.html |
| Drawing | http://127.0.0.1:5174/draw.html |
| Chronicle | http://127.0.0.1:5174/chronicle.html |
| Administration | http://127.0.0.1:5173/ |

The single authenticated Indexus node listens at 127.0.0.1:21030, its issuer at
22030 and monitoring at 19030. Services and logs are recorded in
`.local/unified-experiences/services.json` and the sibling log files.

## Imported data

- `DvFMV2020idx0001`: 546,278 native Maison/Vente records from the existing 2020
  CSVs; five additive metrics (price, area, price/m², shifted latitude/longitude).
- `DrawAdaptive0001`: 69 native content records restored and read back exactly
  from the previous local drawing database.
- `AromeWinter00001`: the active winter weather catalogue.
- `LocalAssetData01`: 18,489 native content chunks representing 16,792 files of
  weather and the five 3D scenes, including their LODs and supplementary data.

Weather/3D content is gzip-compressed, SHA-256 checked, and split into bounded
256 KiB compressed chunks. The browser and workers read these payloads through the shared SDK
`ContentAssets` → `Network.getContentRecords`, using the same P2P proxy as
DVF and drawing. There is no separate asset adapter or file fallback. These are
LOD blocks stored in Indexus, **not** one native spatial record per sample or
LiDAR point. Their existing client LOD loaders continue to choose the blocks.
DVF and drawing use native spatial records directly.

The active database is approximately 2.04 GiB. Restarting does not reimport
sources. The launcher waits for all 546,278 DVF records in the root aggregate.
The local node uses a 1.5 GiB Go soft memory limit, not a hard RSS cap. The SDK
content cache is bounded at 8 MiB per execution context, with four wire slots
per Network. Renderer caches remain independently bounded.

The initial offline seed is sealed. Normal authenticated client writes remain
available. Original source files are untouched.

## Compact summaries and one storage format (2026-11-06)

The summary cache is a compressed radix tree. It retains canonical sources,
branching prefixes and immediate ownership boundaries. Unary prefixes are
virtual positions on an edge, resolved without allocating another node.
Native writes recompute the compressed ancestor path after commit. A rebuild
streams one consistent inventory, logs concurrent deltas and publishes a new
tree atomically. Remote contributions remain versioned and certified-holder
checked; foreign subtrees are opaque to avoid double counting.

Same local collections, before/after GC (full measurements in
`.local/compact-summary-audit/report.json`):

| Measurement | Before | After |
| --- | ---: | ---: |
| Canonical source zones | 552,959 | 552,959 |
| Cached summary nodes, including sources | 6,268,292 | 710,109 |
| Separate boundary registry entries | 6,268,292 | 0 (single local owner) |
| Retained Go heap | 2,156.6 MiB | 200.3 MiB |

Final measured physical footprint is about 357 MiB. SHA-256 comparisons
confirm identical canonical records, zone sequences, retry receipts and
mutation history against the original archive.

The old full-prefix registry, redundant direct-row map and pending-prefix
scheduler have been removed. Outbound timers are pruned when a boundary is
no longer present. Membership changes retain the distributed ownership
boundaries needed by the existing protocol.

Storage has one layout, `indexus-flat-1`: namespaced record and retry-receipt
values in one bucket per zone. There is one database-level format marker,
no per-zone format flag, no dual-format accessor and no runtime migration
path. Unsupported files are refused explicitly. Transactional capacity
counters, fsync, mutation history, authority proofs and retry receipts remain.
The inventory cursor epoch remains part of the current protocol so old
cursors cannot become valid after a physical rewrite.

The active file is 2,195,181,568 bytes, including about 44.7 MiB of reusable
free pages after metadata cleanup. Live values account for 1,633,836,249
bytes. Mutation history is only 170,244 value bytes across 69 entries;
it was not the cause of the previous multi-gigabyte Go heap.
Planning/other metadata values occupy about 25.3 MiB. The previous nested
bucket layout occupied 3.71 GiB; removing the nested buckets reduced that to
about 2 GiB, while radix compression fixes the separate RAM amplification.

Measurement artifacts, heap profiles, integrity comparisons and test results
are under `.local/compact-summary-audit/`. These are local audit artifacts,
not an additional supported runtime format. The older archive
`.local/unified-experiences/backup.legacy-20261106-before-flat.db` remains a
separate point-in-time backup, consumes disk space, and is never opened by
the apps. No production deployment or migration has been performed.

Optional diagnostics use `go build -tags diagnostic -o /tmp/indexus-diagnostic ./cmd/node`.
After cleanly stopping the normal node, run the same configuration with
`INDEXUS_LOCAL_DEBUG_PORT=19031 /tmp/indexus-diagnostic serve -config node.json`.
Never run both processes against the same database. They bind to
127.0.0.1 only, separately from public node/monitoring muxes. Use
`/debug/memory`, `/debug/summary` and `/debug/pprof/heap?gc=1` for comparable
measurements. RSS also includes file-backed Bolt pages; it is not retained
Go heap or private memory. The mapped file can remain resident and is
reclaimable by the operating system.


## SDK alignment

See [SDK alignment audit](sdk-alignment.md). All four app data paths now use
`js-indexus-sdk` networking. The Python asset gateway has been removed from
source and the local service registry. Weather/3D builds no longer package
content snapshots; a running Indexus API and seeded content collection are
required. Basemap providers and the small France clipping mask remain reference
resources, not application content blocks.


L’organisation des points d’entrée et de la connexion partagée est décrite dans
[Organisation des expériences](experience-organization.md).
