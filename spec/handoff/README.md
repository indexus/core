# Bounded granular recovery model

`GranularRecovery.tla` explores one donor/receiver authority chain, two child
zones and their parent. It separates durable freeze, certification, emission,
installation and the donor's installation ACK. Routing membership and a
working global Knowledge builder are not prerequisites for writing an already
installed zone. A single transient disconnect/lost response preserves durable
state, including a receiver installation whose ACK has not arrived.

This is a bounded abstraction, **not a verification of all Go executions or a
64-node exhaustive proof**. `Stage` abstracts the final mirror and durable seal
certification. Retransmission after installation stutters; Go fault tests
separately verify idempotent replay does not overwrite later ACKed writes.
It does not model simultaneous distinct overlapping authority operations,
cryptography, OS/fsync bugs, unbounded partitions, real-time latency or crashes
that lose durable storage. Those are not covered by the reported state count.

Under weak fairness for individual transfer steps and eventual reconnection,
TLC checks single-writer authority, retention of ACKed state at the writable
holder, children emitted before parent freeze, regional close after every
installation ACK, and eventual regional closure.

Two negative controls must fail:

* `MetadataBlocked.cfg`: retry requires an unavailable global metadata
  builder. Safety can hold while eventual closure fails. It models the
  scheduling dependency of the old recovery path, not a claim that an actual
  network or builder will remain stuck forever in production.
* `UnsafeThaw.cfg`: a timeout may reopen an already emitted source. TLC must
  find two possible writers. Removing durable fences is not a recovery fix.

Use the [official TLC command-line tools](https://github.com/tlaplus/tlaplus/blob/master/USE.md).
The reproducible runner pins the official
[v1.7.4 jar](https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar)
(SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`).
The binary is not vendored. Java 11+ is required. We use one worker, including
for temporal checks, rather than relying on parallel liveness behavior.

```bash
python3 spec/handoff/check.py --jar /path/to/tla2tools.jar --out /tmp/indexus-tlc
```

Exit 0 from the runner means the positive check passed **and** both intended
counterexamples were found, not that all three model variants were safe.
Logs and machine-readable counts are saved in the requested output directory.

## Geometric subdivision and empty space

`SubregionAuthority.tla` independently checks a donor and receiver transferring
three abstract geometric pieces, one at a time. A piece includes unwritten
addresses: permission moves with its certificate, without requiring a prior
row or ACK. The source retains the exact complement. Capture, fencing, final
seal, emission and installation are separate actions. One crash preserves the
chosen piece; recovery resumes that same choice. Weak fairness plus recovery
implies eventual complete coverage; `SingleWriter`, `ACKReadable` and
`ResidualWritable` hold in the bounded graph (2,318 states).

`UnsafeReselect.cfg` deliberately chooses a different piece on recovery while
retaining the old fence. TLC finds a double-writer counterexample (439 states
visited before failure). The Go implementation must therefore resume the
persisted output region, not re-run its inventory-based choice after a crash.
`TestHandoffGrainMovesFreshAddressesBeforeWholeJoin` is the implementation
bridge: both global frame builders stay locked through the first completed
piece, a new address is writable only on its receiver, retry retains the exact
certificate, and Join subsequently acquires the residual grants.

This second model abstracts independent geometric pieces; it does not prove
ordering of overlapping parent/child summary zones across operations, bound
the number of newly born rows in a piece, or bound wall-clock freeze duration.
The 512-zone selection in Go is advisory under concurrent insertion, not a
hard cap. Infinite partitions have no finite availability guarantee. Neither
model proves 16,000 writes/s or models the complete autoscaler.

The runner now expects **two positive graphs and three negative controls**.
A passing runner means all five expected outcomes occurred.

## Isolation of independent authority tokens

`TokenIsolation.tla` starts with two certified, disjoint terminal source grants.
One receiver is permanently partitioned. With per-token serialization and two
available worker slots, the other grant must still install and finish under
weak fairness, while ACK retention and single-writer safety hold. The
`SerialDisk.cfg` negative control retains the former disk-wide network-length
serialization; TLC must find a liveness failure for the healthy receiver.

This models **one blocked and one healthy operation**, not an unbounded number
of partitions with finite resources. Two slow operations can occupy both local
worker slots until their RPC/deadline returns. The bound controls disk pressure;
it is not a limit on the number of nodes or machines in the cluster. Operations
consuming the same token remain serialized and the normal transactional
one-successor checks still apply. The token-gate implementation is tested for
cancellation and reference lifetime. The integration test
`TestIndependentTokenFinishesWhileAnotherReceiverIsPartitioned` fails on the
original `main` admission policy and passes with the new one without thawing
the partitioned source zone.

There are now **three positive models and four expected negative controls**.
