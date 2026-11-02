# Handoff

A zone handoff is one pipeline. Membership does not change until a later topology CAS.

## Capture

The mirror opens under the zone gate before the snapshot boundary is published (`OpenMirrorThenSnapshot`). Otherwise a write can fall between the snapshot and the mirror.

Under the gate:

```text
open mirror
establish immutable snapshot boundary S
```

Then the gate is released.

```text
Snapshot = { seq ≤ S }
Mirror   = { seq > S }
```

The switch is atomic with respect to mutations. Copy of `seq ≤ S` and mirror of `seq > S` then run together.

## Three states

`READY` in older notes collapsed two different facts. They are not the same.

```text
PREPARED
    snapshot copied
    mirror converged
    donor still accepts writes

CUTOVER_READY
    frozen at F
    receiver applied through F

ACTIVE
    topology CAS committed
    receiver is in V_active for the zones it captured
```

```text
open mirror + snapshot S
        ↓
copy seq ≤ S  ||  mirror seq > S
        ↓
converge
        ↓
PREPARED
        ↓
freeze @ F
        ↓
flush through F
        ↓
CUTOVER_READY
        ↓
durable intent
        ↓
topology CAS
        ↓
ACTIVE
```

The code identifier `Ready()` means `CUTOVER_READY` (freeze acknowledged), not `PREPARED`.

`DAG-1` as intended: a changed child that is `PREPARED` lets the parent start preparing. The parent does not wait for the child's freeze.

The scheduler starts a parent once changed children are `PREPARED`. Freeze is a later wave (`DAG-1`).

`ACT-1`: a component `C` may commit only when every zone in `Changed(C)` is `CUTOVER_READY`.

```text
Changed(C) = { z | Owner(z, V) ≠ Owner(z, V ⊕ C) }
```

Independent components do not wait for each other. Activating `C1` while `C2` is still copying is incremental relief, not a bug. What is forbidden is activating one zone of `C` while another zone of the same `C` is not `CUTOVER_READY`.

## After cutover

The donor is `FORWARD_ONLY`. A trace names the new owner. Residual bytes are not a read.

An acknowledged write survives abort of the pipeline (`HND-2`), relative to the failure model.

Residual may be deleted only under `GC-1`: the receiver's state through `F` is durable, the activation is durable, and the donor is fenced `FORWARD_ONLY`.

## Recovery

On restart the role comes from the persisted view: `view.Owner(z) == me`, or this process is not the owner. Remembering "I was the donor" does not count.

A persisted intent is not aborted.
