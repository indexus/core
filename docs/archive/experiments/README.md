# W1 and balloons

## W1

Still not part of the running control path.

`PlanSkeletonRefine` and `PlanSkeletonMerge` live in `internal/protocol/experimental.go` and return `ErrNotWired`. Autoscale does not call them.

Design notes: `docs/archive/protocol-2026-09/05-w1-stable-skeleton.md`.

## Balloons

Wired in `internal/protocol/balloon.go`, `transition.go`, and `reconfiguration.go`.

```text
BalloonSnapshot → PlanBalloon → DesiredTopology
                              → BuildTransition → ADD/MOVE/HANDOFF/RETIRE
                              → ColdReconfiguration (hot preempts cold)
```

Autoscale still does not call balloons. Spec: `docs/protocol/cold-reconfiguration.md`, `docs/protocol/priorities.md`. Historical design: `docs/archive/protocol-2026-09/08-p2p-control-plane-balloons.md`.
