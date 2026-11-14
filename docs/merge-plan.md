# Merge plan: refactor/layers-v2 -> integrate/w3 (2026-11-14)

Base everywhere: `refactor/layers-v2` (core 4eb4d8a, sdk-js 9068a29,
dashboard 9a725d9, experiences 0145045). Integration branches `integrate/w3`
live in `/home/claude/ix/wt-int/<repo>`. Nothing is pushed.

"behind/ahead" is against `refactor/layers-v2`. A branch that is an ancestor
of `refactor/layers-v2` is not listed (already merged: core refactor/w3-node,
sdk-js refactor/w3-compose, all w2/w3 lanes branches, refactor/base, ...).

## Branch map

### core

| branch | head | behind/ahead | contained in | note |
|---|---|---|---|---|
| fix/node-resources | f808c24 | 1/4 | feat/bulk-ingest | nothing to merge on its own |
| proto/zonelog | e3e37a0 | 1/4 | feat/bulk-ingest | idem |
| design/batch-ingest | 64aeb2f | 0/11 | feat/bulk-ingest | idem; also the base of feat/weather-prep |
| feat/bulk-ingest | eeac272 (moving) | 0/44 | - | carries all of the above |
| feat/ixrb-golden | 7e13ed5 | 0/41 | - | patch-equivalent to 23ed27d on feat/bulk-ingest (`git cherry` -): superseded, do not merge |
| feat/weather-prep (wt-e) | 64aeb2f | 0/11 | - | new step-E agent, no own commit yet |
| backup/w3-node-fold | 16dd42c | 5/3 | - | backup; 2 commits patch-equal to v2, eb9749c superseded by 0a85553: obsolete |
| refactor/layers-wave1 | 11f4da1 | 45/3 | - | three merge commits whose parents are in v2; merge is a no-op: obsolete |

Dry runs (`git merge-tree --write-tree`):
- feat/bulk-ingest @8eced71 + feat/ixrb-golden @7e13ed5: clean; built and the
  whole `go test ./...` green (Go 1.26).
- feat/bulk-ingest @eeac272 (now includes IXRB v2 and the golden file) +
  feat/ixrb-golden: CONFLICT add/add `indexus/testdata/records/basic.bin`
  (v1 vs v2 golden). Resolution: drop feat/ixrb-golden, keep bulk's file.
- feat/bulk-ingest @eeac272 alone onto v2: fast-forward; `go build ./...`,
  `go test ./indexus/... ./internal/adapter/...` green.

### sdk-js

| branch | head | behind/ahead | note |
|---|---|---|---|
| refactor/w3-compose | 4ed25f9 | 0/0 | already in v2 |
| refactor/w3-weather | 9068a29 | = v2 | uncommitted work only, ignored |
| refactor/slim | 986aa0a | 0/20 | fast-forward |
| refactor/w3-native (wt-e) | 986aa0a | = slim | new step-E agent, uncommitted work only |
| refactor/layers-wave1 | c603fc9 | 72/5 | old wave-1 merges; merging resurrects src/grid and old gpu-check dist that v2 deleted: obsolete |

### dashboard

| branch | head | behind/ahead | note |
|---|---|---|---|
| refactor/slim | 800b614 | 0/1 | fast-forward |

### experiences

Containment chain: refactor/w3-weather = explore/scene-v2 (0e3f66b)
⊂ design/collections ⊂ design/buildings-v2 ⊂ explore/progressive.
explore/buildings and explore/vegetation are in all of them.
refactor/slim = explore/progressive @3105cbe + afc889d.

| branch | head | behind/ahead | contained in |
|---|---|---|---|
| refactor/w3-weather, explore/scene-v2 | 0e3f66b | 0/18 | explore/progressive |
| design/collections | 1c8d0fe | 0/21 | explore/progressive |
| design/buildings-v2 | 52017c2 | 0/22 | explore/progressive |
| explore/buildings | 46d7401 | 0/6 | everything above |
| explore/vegetation | edc3a99 | 0/9 | everything above |
| explore/progressive | 7884584 (moving) | 0/35 | - |
| refactor/slim | afc889d | 0/27 | - (merge with progressive head: clean) |
| refactor/w3-native (wt-e) | 6526f24 | - | step-E agent, no own commit yet |
| explore/veg-crowns-wip | 4b4e0e9 | 0/22 | - (stopped agent's WIP, one failing test; conflicts with progressive in explore/main.js, vegetationLayer.js, vegetationSplats.js, vegetationTree.js): leave out |

## Order

1. sdk-js: ff refactor/slim. Done (integrate/w3 = 986aa0a).
2. dashboard: ff refactor/slim. Done (integrate/w3 = 800b614).
3. experiences: ff explore/progressive @6526f24, merge refactor/slim (clean),
   merge explore/progressive @7884584 (clean). Done (0bcd994). Re-merge
   explore/progressive when its agent stops.
4. core: once feat/bulk-ingest is final, fast-forward integrate/w3 to it
   (it already carries fix/node-resources, proto/zonelog, design/batch-ingest
   and the golden test). Do not merge feat/ixrb-golden. Then merge
   feat/weather-prep when step E is done.

## Cross-repo blocker

feat/bulk-ingest 12df141 moved IXRB to version 2 (version byte + padding to
4-byte payload offsets) and rewrote `indexus/testdata/records/basic.bin`.
sdk-js integrate/w3 (refactor/slim) still decodes version 1: its decoder
rejects the new golden file ("truncated IXRB"), and its copy
`src/api/testdata/records/basic.bin` is the v1 file. sdk-js needs an IXRB v2
reader and the new golden file before the core and SDK can ship together.

## Lean cleanup on integrate/w3 (done)

Only files referenced nowhere (code, docs, package scripts, Vite inputs):
- experiences 13f20ad: lab-*.html, src/lab/*, scripts/lab/buildings_subset.py,
  scripts/lab/buildings-bench.js, scripts/research/vegetation/{explore-bench.js,extract.py}.
  Kept as referenced: research/collections fixtures+results (test_collections.py,
  docs/collections.md), public/draw/*.png (drawing examples, emitted by vite),
  scripts/lab/import-records.js (scripts/world/prepare.py).
- sdk-js 206ec17: scripts/bench/records-decode.mjs. Kept wire-decode.mjs
  (imported by scripts/perf/run.mjs) and perf/baseline/node.json.
- dashboard 0465eab: scripts/multi_client_storm.js. Kept
  data/world_density_100k.csv (load_density.js default, README) and ops/demo.

Branches: core refactor/layers-wave1 deleted (was 11f4da1; its merge onto v2
changes no file). Kept, not contained: core backup/w3-node-fold (merging adds
zone_keys tests and conflicts in docs/protocol/query.md), sdk-js
refactor/layers-wave1 (c603fc9 masks fixture, on files v2 later moved),
experiences explore/veg-crowns-wip (stopped agent's WIP).
