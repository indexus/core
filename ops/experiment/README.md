# Experiments on a live network

What is measured and why: [p2p-experiment.md](../../docs/benchmarks/p2p-experiment.md).

| File | Role |
| --- | --- |
| `../../cmd/experiment` | `load` (scenarios, concurrent readers), `observe` (polls `/metrics`), `audit` (read-back, double owners, totals) |
| `report.py` | per-run summary and the scaling table across runs |
| `cluster_local.sh` | N real node processes on loopback |
| `aws/` | disposable AWS stack and the one-command campaign |

## Local

```
go build -o bin/node ./cmd/node && go build -o bin/issuer ./cmd/issuer && go build -o bin/experiment ./cmd/experiment
COMPACTION=false BIN=$PWD/bin N=16 DIR=/tmp/exp ops/experiment/cluster_local.sh up
cd /tmp/exp && N=16 TARGETS=$(paste -sd, targets) MONITORS=$(paste -sd, monitors) \
  ISSUER=http://127.0.0.1:22000 EXPERIMENT=$OLDPWD/bin/experiment PCT=15 \
  $OLDPWD/ops/experiment/aws/scenarios.sh /tmp/exp/results
python3 $OLDPWD/ops/experiment/report.py /tmp/exp/results/*
DIR=/tmp/exp $OLDPWD/ops/experiment/cluster_local.sh down
```

One host shares its CPUs between every node and the load: local runs find
defects and per-node costs, not throughput.

TLS: `cluster_local.sh` runs plain HTTP. The agent runs TLS when given a CA.
HTTP/3 between nodes (NET-1) needs the node built from the `quic/` module,
which links quic-go; the production node (`cmd/node`) and the loader
(`cmd/experiment`) link no QUIC stack and speak HTTPS over TCP
([docs/http3.md](../../docs/http3.md)):

```
(cd quic && go build -o ../bin/node ./cmd/node)   # instead of ./cmd/node
```

```
bin/experiment ca -dir /tmp/exp/ca
bin/experiment agent -slots 8 -node bin/node -dir /tmp/exp/slots -issuer http://127.0.0.1:22000 \
  -ca /tmp/exp/ca -bootstrap https://127.0.0.1:21100 &
curl "http://127.0.0.1:22100/spawn?genesis=1&wait=ready"; curl "http://127.0.0.1:22100/spawn?wait=ready"
export SSL_CERT_FILE=/tmp/exp/ca/ca.crt   # for load, observe, audit and curl
```

`GET /metrics` reports `transport.http3`, `transport.tcp` and `transport.fallbacks`.

## Dashboard

`experiment dash` is a control room for a cluster run by agents (local or on
your own machines), bound to localhost:

```
bin/experiment dash -agents http://127.0.0.1:22100 -issuer http://127.0.0.1:22000
# http://127.0.0.1:8090
```

- Controls: new cluster of N vnodes, +1 / +4 vnodes, crash or restart a vnode,
  start and stop a load (rate, scenario, duration, readers).
- Indicators: acknowledged, offered and refused writes/s, p99, vnodes,
  machines, handoffs in flight, knowledge per vnode, busiest/mean, knowledge
  versions, HTTP/3 share.
- Charts over 30 min: writes/s with the vnode count, latency p50/p99,
  handoffs in flight with knowledge per vnode.
- Network: the XOR trie of vnode addresses (linear or radial, as in Genesis),
  sized by items, coloured by load; open handoffs as dashed arrows from donor
  to receiver; a click selects a vnode.
- Balance bars per vnode and a journal of vnodes up/down, handoffs started and
  ended, and controls.

It reads only `/metrics` and the agents' `/slots`. On AWS the nodes are not
reachable from outside their security group: read the run's `push.jsonl`.

## Ladder on machines (AWS)

When Claude's sandbox cannot reach AWS, run `ops/experiment/aws/bridge.sh` in
your own terminal: it runs only `aws/run.sh`, with parameters Claude writes to
`bridge/request.env` and that the script checks against fixed bounds (at most
16 hosts, TTL at most 180 min by default). Progress: `bridge/status.env`,
`bridge/logs/`.

```
MODE=push HOSTS=8 SLOTS=8 SIZES="8 16 32 64" LOADERS=2 ops/experiment/aws/run.sh
```

`LOADERS=k` adds load machines (LOAD-SYNC): each runs `experiment loadagent`,
and the coordinating one gives every step to all of them with one start time
and 1/k of the rate each (own seed, own id prefix); their seconds are summed and
their acknowledged keys merged before the audit. `NET=tcp` runs the production
node (HTTPS over TCP) instead of the `quic/` node.

Each step also records, in its directory: every node's full `/metrics` at the
first and last poll (`metrics-first.json`, `metrics-last.json`; `push.jsonl`
derives `mesh_by_kind`, the service time per mesh request kind, and the busiest
node's share), and every node's and load machine's goroutine stacks three
quarters into the step (`stacks/node-*.txt`, `loader-*/stacks.txt`;
nodes expose `/debug/stacks` only when the agent starts them).

`/metrics` times a write at the node that received it
(`writes.latency_us_log2`, receipt to acknowledgement, relay included) and the
store's group commit (`disk.commit_us_log2`: one transaction and its fsync;
`disk.wait_us_log2`: one write from submission to its commit's end;
`disk.writes / disk.commits` is the mean group). Buckets are powers of two in
microseconds; `push.jsonl` gives their p99 per step (`write_p99_ms`,
`commit_p99_ms`, `commit_wait_p99_ms`).

When a collection's exact total differs from what was acknowledged, the audit
reads back every acknowledged key of that collection through every node
(AUDIT-2): `mismatch_keys_lost` counts the keys found on none, i.e. lost writes;
zero means the total read itself is wrong.

Per size, the load machine starts at 300 writes/s per vnode (`PUSH_START`) and
multiplies by 1.5 each 40 s step (`STEP_SECONDS`) until less than 95% is acknowledged or the sentinel stops
the step; a size is climbed only if the previous one had a green step.
`results/<run>/push.jsonl` has one line per step (offered, acked, per vnode,
audit, sentinel reason). No cap: the machines are the resource. One
`c6i.2xlarge` load machine; if it sheds arrivals while nodes are idle, the
loader is the limit, not the cluster.

## Machines on demand (AWS)

The cluster starts its own machines as the load needs them. The ceiling is
the least of 64 machines, what `BUDGET` (dollars, default 5) pays for `TTL`
minutes at `HOST_PRICE`, and the account's on-demand vCPU quota; `HOSTS_MAX`
lowers it. host 0's provisioner hook (`elastic/spawn.sh`) launches one instance
from the run's launch template when fewer than `SPARE` slots (default: one
machine's worth) stay free. The new host registers itself under
`agents.d/` in the run's bucket once its agent answers; the hooks, the
observer and the audit list machines from there. Host 0's role may only start
instances from a launch template and pass them the run's own role; teardown
ends every instance tagged with the run, then looks once more. With
`MODE=steps` the load machine is sized from the peak (8 x `STEP_RATE`), and
`live.py` plots its CPU: near 100 % the client is the limit, not the cluster.
Not yet run on AWS: the policy and the template are untested, and 64
`c6i.2xlarge` is 512 vCPUs, likely above the account's quota.

## Ladder

`ladder_local.sh` runs one ladder step: per pass a fresh TLS cluster, the
sentinel, uniform writes at `RATE` per vnode against `CAP` per vnode (CAP-2),
the audit and the teardown, also on failure. It stops at the first red pass.

```
BIN=$PWD/bin N=4 PASSES=3 RATE=80 CAP=100 ops/experiment/ladder_local.sh /tmp/ladder/step1-n4
```

`experiment sentinel -agents URL -out DIR [-on-stop CMD]` polls every node's
`/metrics` and exits 3 on the first stop rule: stagnation (writes neither
acknowledged nor refused), a handoff open more than 2 min, one operation tried
3 times, knowledge versions split for 60 s with no handoff open, knowledge
above 2 KB per vnode, a node that stops answering. The incident (reason, last
metrics of every node, the poll history) goes to `DIR/incident`.
The AWS campaign always runs TLS with a CA made for the run; `NET=h3`
(default) builds the node from `quic/`, `NET=tcp` runs the production node.

## AWS

Needs an AWS CLI with credentials and Go (no Terraform). From the repository root:

```
ops/experiment/aws/run.sh                  # 8, 16, 32 nodes
SIZES="16 32 64" ops/experiment/aws/run.sh
ops/experiment/aws/run.sh destroy          # remove a stack left behind
```

- Every resource is created for the run (its ids in `aws/.state/<run>.ids`) and tagged `Project=indexus-experiment`:
  the live deployment in `ops/deploy` is never touched.
- One fresh stack per size, destroyed before the next size starts.
- The stack is destroyed on success, on error and on Ctrl-C. Every instance also
  terminates itself at a fixed deadline (`TTL`, default 90 min) that survives
  reboots, in case the script itself dies.
- No port is open to the internet; nodes talk inside their security group and
  results travel through the run's S3 bucket, deleted with the stack.
- Defaults: `c6i.large` nodes, one `c6i.2xlarge` load machine, eu-west-3.
  The stack creates its own VPC and public subnet; `SUBNET_ID` uses yours instead.

Cost order of magnitude, on-demand eu-west-3: sizes 8+16+32 take about 25 min
each, a few euros in total; 16+32+64 about twice that.

Results: `ops/experiment/results/<run>/n<size>/<scenario>/` with `load.jsonl`,
`metrics.jsonl`, `audit.json`, and `report.md` across all sizes.
