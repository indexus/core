# Indexus quickstart

Open a small 3D neighbourhood in one Docker container. The sample is a 300 m
wide extract of Anglet, France, with terrain, aerial imagery, buildings and
LiDAR vegetation. It contains six collections, including its scene catalogue.

The data archive is **9,759,636 bytes** compressed (about 9.76 MB), with about
17 MB of prepared data. It includes 239 building mesh records and their 239
fine-detail records, 21,232 vegetation records, 102 terrain tiles, 40 aerial
imagery records and one scene entry. Mesh records can be parts of buildings;
this is not a count of distinct houses.

This is a locally tested preview. The public image and sample release are not
published yet. A new user cannot pull the proposed GHCR tag until publication.

## Build locally

Requirements: Docker Desktop with Compose/BuildKit and a recent Chrome or Edge
with WebGPU. Building the image also requires the sibling `core`, `sdk`,
`dashboard` and `experiences` checkouts. The Explore checkout must include the
standalone `scene` mode and configurable initial scene used by this image.

For maintainers, generate the small archive from the prepared Anglet source
exports with [`build-small-3d.py`](../scripts/local/build-small-3d.py):

```sh
python3 scripts/local/build-small-3d.py \
  --sources /path/to/prepared/collections --prep /path/to/prep \
  --out /path/to/new/output
```

Put `indexus-sample-3d-mini-v1.tar.xz` in `quickstart/sample/`. Preserve its SHA256
file and override `INDEXUS_SAMPLE_SHA256` if rebuilding an archive. The supplied
Compose hash identifies the archive validated on 17 November 2026.

From `core/quickstart`:

```sh
docker compose up --build
```

Use `INDEXUS_SDK=../../sdk-js` if the SDK checkout has that name. Open [the getting-started guide](http://localhost:5174/). It explains the separate
collections, checks the local node and includes a runnable catalogue read. Follow
its link to [the 3D scene](http://localhost:5174/explore.html). The guide also
includes a live nearby read: five indexed building records within 100 metres
of the scene centre, with approximate distances. Use matching preview SDK and
app revisions; this read opts into the node’s terminal-record endpoint. This image defaults to the
small scene with the weather and sales overlays off; no extra data download
is needed for its geometry or photo. The external base map still needs network
access. This sample does not include the weather or property-sale collections.

`docker compose down` stops the app and preserves its data volume for the next
start. Set `INDEXUS_PORT` if 5174 is occupied. Only the public gateway port is
bound to the host loopback interface.

## Validation and release gates

The six batches passed `tools/prep verify`. The sample was built into a
linux/arm64 image and its actual 3D rendering inspected in Chrome. Details,
API count comparisons, first-start/restart checks and timings are recorded in
the launch journal. Do not turn a local boot time into a download-to-map claim.

The mini image and its guide home page were also built and exercised on amd64
under Docker Desktop emulation: all six collection counts matched on first start
and restart. This is not a native amd64 hardware or browser-rendering test.
Native amd64 hardware remains to be checked. The Go executable is named `indexus-node` to
avoid the observed emulation collision with an executable called `node`.

The image preserves source and Go licence files; see [runtime notice inventory](NOTICES.md)
for the inspection scope and remaining checks.

Before public distribution: verify source attribution and acquisition metadata,
software/dependency notices, publish the image and checksum-verified sample,
exercise the pull-only path on a clean machine, then have three people outside
the project start it unaided in under five minutes. No external-user gate is
claimed yet. The macOS alternative script remains a separate, untested preview.

Indexus reads eventually updated summaries. This demo is not a global snapshot;
one serving copy per zone does not provide automatic recovery from disk loss.
