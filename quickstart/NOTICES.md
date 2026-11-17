# Runtime notice inventory

The Docker image preserves the licence files of the source checkouts it builds:

| Component | Location inside the image |
| --- | --- |
| SDK | `/opt/indexus/sdk/LICENSE` |
| Dashboard / gateway | `/opt/indexus/dashboard/LICENSE` |
| Core | `/opt/indexus/notices/core/LICENSE` |
| Experiences / compiled browser app | `/opt/indexus/notices/experiences/LICENSE` |
| Go distribution used to build the binaries | `/opt/indexus/notices/go/LICENSE` |

These are copies of the current files, not a licence change. An agreed future
licence is not automatically applied to existing source metadata or an image.
Keep these files readable by the image's unprivileged runtime user.

## Inspect an image

From the core checkout, with a locally built image:

```sh
INDEXUS_IMAGE=indexus/quickstart:mini-3d-notices
docker run --rm -i --entrypoint node "$INDEXUS_IMAGE" --input-type=module \
  < scripts/local/inspect-runtime-notices.mjs > runtime-notices.json
```

The script lists JavaScript package metadata in the shipped SDK, gateway and
global Node tools, declared licences and top-level notice files. It follows
package links once per physical directory and identifies test-fixture metadata
separately. It does not contact registries or change the container.

## Initial inspection, 17 November 2026

The inspected arm64 image contained 253 package metadata entries: 249 package
entries and four test fixtures. No scanned entry lacked a licence declaration.
Fourteen entries had no top-level notice file after the first-party notices
were added. That list includes fixtures and packages whose notices may be
covered by their parent distribution. It is a review list, not a conclusion
that fourteen packages are unlicensed or that every other package is cleared.
The base image separately contained 107 Debian package entries.

All four copied Indexus licence files were compared byte-for-byte by SHA256
against their source checkouts. The Go licence was readable in the runtime
image. Node's base image already includes `/usr/local/share/doc/node`; Yarn
also has its own distribution notice. The inventory is scoped to its declared
roots and does not claim to cover every file in those distributions.

## Still required before public distribution

- Reconcile the chosen project licence, rights-holder wording, source files and
  package metadata through the approved publication process.
- Resolve the review list, checking parent/aggregate notices before adding or
  removing anything. Preserve the third-party terms that actually apply.
- Inventory the dependencies bundled into the browser assets separately; an
  installed runtime-package scan does not identify every minified component.
- Review Node/Go binary notices and the base image's OS notices, and preserve
  applicable licence texts and source-offer obligations where required.
- Complete the sample data's provenance and attribution. Software notices do
  not cover IGN imagery, terrain, building or vegetation source data.
- Capture immutable image/source references and retain the release inventory.

This inspection is not a complete SBOM or legal clearance. No public image,
licence migration or data release is authorised by this inventory alone.
