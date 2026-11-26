# Resource sizing lab

This deterministic resource model is separate from the Go protocol simulator.
It cannot prove authority safety or measure client latency. Its outputs label
workload demand, not synthetic successful ACKs. It shares the fleet renderer
with the AWS experiment dashboard, not a second copy of that renderer.

```bash
node --test ops/experiment/sizing/model.test.mjs
node ops/experiment/sizing/sweep.mjs /absolute/results
node ops/experiment/sizing/build-view.mjs /absolute/sizing.html --page
```

Open the resulting self-contained page in a browser. Omit `--page` to embed the
fragment in a host which supplies the visualization theme. All assets are
embedded; no telemetry is uploaded and no AWS resources are created.

The controls compare slot limits, trigger percentages, copy budgets, reserve
percentages, write cost, data density, boot time and collection policy. Copies
move load progressively; dirty work, resource excess and unfinished copies are
visible. A fixed `warmHosts` override exists only for explicit controlled tests;
the default and UI use a resource percentage.

See [assumptions, 465 cases and conclusions](../../../docs/benchmarks/resource-sizing-2026-11-26.md)
and [the common telemetry contract](../dashboard/README.md).
