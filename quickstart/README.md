# Indexus quickstart

Run one local node, its gateway and Explore with weather and property-sale
collections. The demo binds only to your computer's loopback address. It stores
its data in a Docker volume and resumes after a restart.

This is a locally tested preview. The public GHCR image and GitHub sample release
are not published yet, so a public pull-only command is not available. Keep this
distinction when linking the quickstart from a launch announcement.

## Build from the sibling repositories

Requirements: Docker Desktop with Compose/BuildKit, and the `core`, `sdk`,
`dashboard` and `experiences` repositories next to each other. A recent Chrome or
Edge with WebGPU is needed for the map.

Build the sample using the prepared batches described in
[`build-sample.sh`](../scripts/local/build-sample.sh), then put
`indexus-sample-explore-v1.tar.xz` in `quickstart/sample/`. Preserve its SHA256
file. The current sample hash in Compose is for the archive verified on
17 November 2026; override `INDEXUS_SAMPLE_SHA256` for a different archive.

From `core/quickstart`:

```sh
docker compose up --build
```

If the SDK checkout is called `sdk-js`, use:

```sh
INDEXUS_SDK=../../sdk-js docker compose up --build
```

Open [Explore](http://localhost:5174/explore.html) or
[property sales](http://localhost:5174/explore.html?data=realestate).
The first start installs the bundled data before the gateway becomes ready.

To stop, run `docker compose down`. The volume remains for the next start.
Use a different `INDEXUS_PORT` if port 5174 is already occupied. The public port
and the services inside the container remain separate.

## What was checked

On 17 November 2026, with core revision `da0734b`, Docker Desktop engine 28.3.3
and platform `linux/arm64`:

- All three Go binaries and the complete image built.
- Nine source batches passed `tools/prep verify` before packaging.
- The archive contains 1,214,310 records and is 88,797,780 bytes compressed.
- The node and gateway became ready 19.1 seconds after a fresh local container
  start. This excludes image build, download and browser rendering.
- Weather and property-sale maps rendered in Chrome through the gateway.
- Root counts for all nine collections matched their source manifests.
- Restart reused all nine installed batches; their counts still matched.
- Demo administration rejected writes with HTTP 403. A token requested with
  write scope through the demo gateway could read but was refused by the node
  for writes (HTTP 401).

The Docker image tested locally is about 837 MB unpacked. This is not a claim
that a new user can download and start it in the measured boot time.

## Architecture validation

The image also built for `linux/amd64` and passed first-start and restart API
checks under Docker Desktop emulation on 17 November 2026. All nine collection
counts matched, the static pages returned HTTP 200, and demo writes remained
refused. This is not a test on native amd64 hardware, nor a separate browser
rendering test on that architecture.

The first amd64 start exposed a packaging collision: invoking the Go binary
with basename `node` supplied unexpected `--no-opt` flags under emulation.
The same executable copied to `indexus-node` accepted its normal flags. The
image now gives the Go server that name, keeping it distinct from Node.js.
The corrected images were rebuilt for both architectures and their API reads
and write denials were checked.

## Before the public release

- Validate native amd64 hardware and a clean machine without development checkouts.
- Publish the image and checksum-verified data archive, with software and data
  licences and attributions checked. Preserve the archive whose hash is shipped.
- Test the pull-only command, network failure, shutdown and restart paths.
- Check external base-map dependencies before claiming an offline demo.
- Have three people outside the project start it unaided in under five minutes.

The example includes weather and property sales, not the full LiDAR scene.
The application reads eventually updated summaries; it is not a global snapshot,
and the one serving copy per zone does not provide automatic disk failover.

The macOS script is an alternative preview and has not been exercised end to
end in this validation. Do not mark it tested based on the Docker result.
