# Indexus Mesh Protocol

**Living spec:** [`docs/protocol/`](protocol/README.md) — pack of 21 September 2026.

**Présentation:** [`docs/protocol/00-presentation.md`](protocol/00-presentation.md) — lecture narrative du protocole (ownership déterministe, mesh adaptatif, handoff, index visible par le client).

The previous specification (R1–R10, Claim/park, zone `/transfer` as ownership)
is archived at [`docs/protocol-legacy-e119861/`](protocol-legacy-e119861/README.md).
It describes the code at `e119861`, not the protocol being implemented on this
branch.

New comments must cite the living spec (gates, `owner = argmin XOR`). Claim/park
named-mark ownership has been removed from the living path.

| Topic | Living spec |
|---|---|
| IDs, XOR, parent/child | [protocol/02-id-xor-model.md](protocol/02-id-xor-model.md) |
| No XOR exceptions | [protocol/03-design-decisions.md](protocol/03-design-decisions.md) D1 |
| Objects, invariants, vnode states | [protocol/04-protocol-spec.md](protocol/04-protocol-spec.md) |
| Handoff / freeze / activation | [protocol/07-handoff-read-consistency.md](protocol/07-handoff-read-consistency.md) |
| Validation order | [protocol/12-validation-gates.md](protocol/12-validation-gates.md) |
| Implementation order | [protocol/17-implementation-roadmap.md](protocol/17-implementation-roadmap.md) |

Code-comment map for the *legacy* single-file layout (do not extend):

| Old reference | Legacy location |
|---|---|
| §4/R10 Named marks, parking, Claim | [protocol-legacy-e119861/ownership.md §3](protocol-legacy-e119861/ownership.md#3-r10--marks-parking-and-claim) |
| §4/R Rebalance | [protocol-legacy-e119861/ownership.md](protocol-legacy-e119861/ownership.md) |
| §4/P Placement | [protocol-legacy-e119861/writes.md](protocol-legacy-e119861/writes.md) |
