# `/sets` block format (IXB2)

Status: contract for the layer refactor of 2026-11-13. The v1 format
(`EncodeSets`, optionally wrapped in `IXS1`) stays the default until both
sides are qualified. This document is the single source of truth: the Go
encoder (`indexus`) and the JS decoder (`sdk-js/src/wire`) are tested
against the same golden files.

## Why

v1 packs columns bit by bit, sends keys as text and quantises metrics. A
client must decode every value one at a time and builds objects per row. IXB2
lays out one block per (parent zone, key depth) as aligned little-endian
columns, so that a client can read every column with
`new Uint32Array(buffer, offset, n)` / `new Float32Array(...)` and hand it to
a `GPUBuffer` without creating any per-row object.

## Negotiation

- Request: `GET /sets?...&format=block`. Every other parameter keeps its v1
  meaning (`deep`, `via`, `refresh`, `envelope`, read policy). `envelope` is
  ignored: redirects always travel in their own section.
- Response: `Content-Type: application/vnd.indexus.block`, body as below.
- A node that does not know `format=block` answers v1
  (`application/octet-stream`). Clients must check the content type.
- Compression belongs to HTTP (`Content-Encoding`), never to the body.

## Layout

All integers are little-endian. Every section starts and ends on a 4-byte
boundary; padding bytes are zero.

```
Header (16 bytes)
  0  [4]u8  magic   "IXB2"
  4  u16    headerBytes = 16
  6  u16    flags     bit 0: a redirects section is present
  8  u32    sectionCount
  12 u32    reserved = 0

Section header (8 bytes), then the body of that kind
  0  u32    sectionBytes   total, header included, multiple of 4
  4  u16    kind           1 = rows, 2 = redirects (unknown kinds are skipped)
  6  u16    reserved = 0

Rows body (kind 1)
  0  u32    rowCount n                 n ≥ 1
  4  u8     parentLength               characters of the parent location
  5  u8     suffixChars s              characters of every key below the parent
  6  u8     keyWords k = ceil(6·s/32)
  7  u8     metricCount m
  8  u32    revision                   0 = unknown (reserved for zone versions)
  12 [parentLength]u8  parent          ASCII, root "@" is sent as length 0
     zero padding to 4
     [n·k]u32   keys                   row-major: row i owns words [i·k, i·k+k)
     [n]u32     count
     [m][n]f32  metrics                column-major: metric j owns [j·n, j·n+n)

Redirects body (kind 2)
  0  u32    count
  then per redirect:
     u16 locationLength, u16 nameLength, u16 ipLength, u16 port,
     location, name, ip (ASCII), zero padding to 4
```

### Keys

A key is the part of a child location below its parent. For parent `p` and
child location `c`, the suffix is `c[len(p):]` (`p` is empty for the root).
Each suffix character is replaced by its index in the routing alphabet

```
0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_
```

(`protocol.Base.IndexOf`). The 6-bit values are concatenated, first character
first, into a bit string read MSB-first across the `k` words: character `i`
occupies bits `[6i, 6i+6)`, word `w` holds bits `[32w, 32w+32)` with bit 0 of
the string in the word's most significant bit. Unused low bits are zero.

Example, suffix `"7a"` (indices 7 and 36), `k = 1`:
`000111 100100` followed by 20 zero bits = `0x1E400000`.

Geometry (client): `Space` writes its cells in the same alphabet. At level
`l` of the full location (parent length + position in the suffix) the 6-bit
cell index is `(r - offset(l)) mod 64`, where `r` is the key
digit above (its index in the routing alphabet) and `offset(l)` the
collection's offset: the routing-alphabet index of character `l mod n` of the
collection name, `n` its length. The offset repeats the name cyclically, so it
is defined at every level up to `SetsPrecision` (32). A kernel needs no
alphabet table: only the offsets and the mask.

This rule addresses the stored data. Locations written under the former
client rule (cells in `A-Za-z0-9-_`, offset undefined past the name) are not
readable under it and must be re-loaded; see `sdk-js/docs/alphabet-migration.md`.
The byte format of this document is unchanged.

### Rows

- Item keys are stripped of their `:reference` suffix and truncated to
  `SetsPrecision`, as in v1. Rows whose keys then collide are **folded by the
  encoder** (count and metrics summed). Keys are unique within a section and
  sorted ascending by their words.
- `count` is `Abelian.Count()`. `metrics[j]` is `float32(Abelian.Metric(j))`
  for `j < m`, where `m` is the largest metric length among the rows of the
  section. Missing metrics are 0. Unlike v1 there is no integer scaling and no
  metric is omitted.
- Sections appear in the order of the requested locations, then by ascending
  `suffixChars`. A location with no rows produces no section.
- A key that does not start with its parent is sent in a section with
  `parentLength = 0` and its full location as the suffix.

### Redirects

Same meaning as the IXS1 envelope: the peer to ask next for `location`.

## Limits

- `suffixChars ≤ SetsPrecision` (32), so `k ≤ 6`.
- `n ≤ 2^32 − 1`, `m ≤ 255`, `parentLength ≤ 255`.
- A decoder rejects: wrong magic, `headerBytes ≠ 16`, a section that overruns
  the body or is not a multiple of 4, `k ≠ ceil(6·s/32)`.

## Golden files

`indexus/testdata/sets_block/*.bin` with their `*.json` expectation are shared
with `sdk-js/src/wire/testdata/`. Any change to this document changes those
files in the same commit, on both sides.
