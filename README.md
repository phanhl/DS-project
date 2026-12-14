# GossipKV

GossipKV is a distributed, in-memory key-value store written in C++17. Clients send `PUT`, `GET`, and `DEL` requests to a single load balancer. The data nodes route requests, replicate updates, and redistribute data as nodes join or leave. All components communicate over TCP using RPC.

- **Server-side sharding** distributes keys across 16,384 hash slots. Each node can serve as the primary for some slots and a replica for others.
- **Asynchronous replication** uses gossip to spread updates and periodic anti-entropy checks to repair missed updates. Reads from a replica can briefly return stale data.
- **Automatic failover** lets an available replica take over when a primary goes offline.

## Quick start

You'll need **CMake 3.16 or later**, a **C++17 compiler**, Make, and Bash. Run the following commands from the `DS-project` directory containing `CMakeLists.txt`.

### 1. Build and start a five-node cluster

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4

./scripts/cluster.sh start 5
./build/kv status
```

The script starts a load balancer at `127.0.0.1:8000` and five data nodes on ports `8001–8005`. Look for `cluster: OK` and `5 of 5 nodes READY` in the status output.

### 2. Write a key and find its copies

```bash
./build/kv put user:3 Minh
./build/kv locate user:3
./build/kv get user:3
```

In this initial configuration, `user:3` maps to slot `2648`. Node `n1` is the primary and `n2` is the replica. The primary returns `OK` as soon as it writes to memory. If the first `get` reaches the replica before the update arrives, it may return `(nil)`. Run `get` again after replication catches up.

Use `local-get` to inspect each node's memory directly. After replication, the first two commands should return `Minh` and the third should return `(nil)`.

```bash
./build/kv local-get n1 user:3
./build/kv local-get n2 user:3
./build/kv local-get n4 user:3
```

### 3. Update and delete the key

```bash
./build/kv put user:3 Mai
./build/kv get user:3
./build/kv del user:3
./build/kv get user:3
```

Writing to an existing key replaces its value. Once the deletion reaches the replica, `get` returns `(nil)` on every node.

For an interactive session, run `./build/kv`. Type `help` to list commands and `quit` to exit the client.

### 4. Stop the cluster

> [!WARNING]
> Stopping the entire cluster erases all keys. GossipKV stores values in RAM. The file `.cluster/coordinator.meta` contains only cluster membership, slot assignments, and migration metadata.

```bash
./scripts/cluster.sh stop
```

## Separate terminals or machines

Build the same revision on each Linux machine using the two CMake commands above. Run each command below from the project directory in its own terminal. Start the load balancer first. Each process stays in the foreground until you press Ctrl+C.

| Terminal | On one machine | Across a LAN with the LB at `192.168.1.10` |
|---|---|---|
| Load balancer | `./run lb 3` | `./run lb 3 192.168.1.10` |
| Node 1 | `./run node 1` | `./run node 1 192.168.1.10` |
| Node 2 | `./run node 2` | `./run node 2 192.168.1.10` |
| Node 3 | `./run node 3` | `./run node 3 192.168.1.10` |
| Interactive client | `./run kv` | `./run kv 192.168.1.10` |

Replace `192.168.1.10` everywhere with the LB machine's LAN IPv4 address. This example waits for three data nodes before assigning slots. For five nodes, use `./run lb 5 192.168.1.10` and start nodes 1 through 5. Omitting the count starts the cluster as soon as two nodes join. Each additional node triggers rebalancing.

The LB listens on TCP port 8000. Node `I` listens on port `8000 + I`. Use a trusted LAN where the LB, nodes and client can reach those addresses. Each node picks its own IP using `ip -4 route get`. On a machine with multiple interfaces or without the `ip` command, you can specify the node's IP last, for example `./run node 1 192.168.1.10 192.168.1.21`.

In the client, run `status` and wait for `cluster: OK`, a nonzero map version and all nodes to be `READY`. Then try:

```text
put name Minh
locate name
get name
```

You can also run a single command such as `./run kv 192.168.1.10 status`. Keep the LB running throughout this session. The foreground launcher keeps coordinator state in memory and runs independently of `scripts/cluster.sh`.

## How routing works

```mermaid
flowchart LR
    C[Client] -->|PUT user:3 Minh| LB[Load balancer]
    LB -->|Round robin| N4[n4]
    N4 -->|RPC for slot 2648| N1["n1 · Primary"]
    N1 -.->|Asynchronous replication| N2["n2 · Replica"]
```

In this example, the load balancer selects `n4`. That node computes `CRC16_XMODEM(key) % 16384`, looks up the slot owner, and forwards the write to `n1`. The response identifies the node that received the request as `via n4` and the node that handled it as `served n1`.

| Command | Behavior |
|---|---|
| `put KEY VALUE` | The primary writes a new version and queues it for replication. |
| `get KEY` | The primary or a ready replica reads from local memory. Other nodes forward the request to the primary. |
| `del KEY` | The primary records a versioned deletion marker (tombstone) so a delayed update cannot restore an older value. |
| `locate KEY` | Shows the slot, primary, replicas, ownership epoch, and slot map version. |
| `local-get NODE KEY` | Reads directly from the specified node's memory without forwarding the request. |

## Cluster configuration

GossipKV uses dynamic sharding for every cluster. By default, each key has one primary and one replica. Run `./scripts/cluster.sh stop` before starting a new cluster on the same ports.

| Command                                     | Data placement after replication                                     |
| ------------------------------------------- | -------------------------------------------------------------------- |
| `./scripts/cluster.sh start 5`              | Each key has one primary and one replica on two distinct nodes.      |
| `./scripts/cluster.sh start 5 --replicas 2` | Each key has one primary and two replicas on three distinct nodes.   |
| `./scripts/cluster.sh start 5 --replicas 0` | Only the primary stores the key. Losing that process loses its data. |

`--replicas R` sets the number of copies in addition to the primary. For `N` initial nodes, choose `0 ≤ R < N`. The target replication factor is `RF = R + 1`. Setting `R = 0` disables replication.

<details>
<summary>Use a different port if port 8000 is busy</summary>

Run these commands in the same terminal so the cluster script uses the same directory for process IDs and logs. Pass the new port to the client with `--port`.

```bash
export BASE_PORT=8300
export RUN_DIR="$PWD/.cluster/8300"
./scripts/cluster.sh start 5
./build/kv --port 8300 status
./scripts/cluster.sh stop
unset BASE_PORT RUN_DIR
```

</details>

## Managing a running cluster

These examples assume a five-node cluster. The cluster script takes a **node number** such as `6`, while the client takes a **node ID** such as `n6`.

| Command | Action |
|---|---|
| `./scripts/cluster.sh join 6` | Start `n6` and rebalance slots automatically. |
| `./scripts/cluster.sh leave 6` | Move data off `n6` before stopping it. |
| `./scripts/cluster.sh pause 1` / `./scripts/cluster.sh resume 1` | Suspend or resume `n1` while preserving its memory. |
| `./scripts/cluster.sh kill 1` / `./scripts/cluster.sh restart 1` | Stop `n1` abruptly or restart it with empty memory. |
| `./scripts/cluster.sh restart-lb` | Validate coordinator metadata before stopping the load balancer, then restart it with the saved slot map. |
| `./build/kv status` | Show node health and per-node counts of primary and replica slots and keys. |
| `./build/kv transfer-status` | Show active and recent slot migrations. |

A node can be `READY` while the cluster is still rebalancing. Use `transfer-status` to monitor migrations and `locate` to check where a key lives after a membership change.

<details>
<summary>Try failover by pausing a primary</summary>

Start with a fresh five-node cluster with the default replica count. Write a key and confirm that `n2` has received its copy.

```bash
./build/kv put user:3 Minh
./build/kv local-get n2 user:3
```

Once `n2` returns `Minh`, pause the primary and check the slot assignment.

```bash
./scripts/cluster.sh pause 1
./build/kv locate user:3
```

Failure detection and failover take a few seconds. Repeat `locate` until the slot is `ACTIVE` with a primary other than `n1`. Read the key, resume `n1`, and check the cluster.

```bash
./build/kv get user:3
./scripts/cluster.sh resume 1
./build/kv status
./build/kv transfer-status
```

</details>

## Tests and benchmarks

The test suite starts its own nodes on localhost.

```bash
./build/kv_tests                  # Run all tests
./build/kv_tests t                # Run the numbered sharding scenarios
bash tests/bench_cli.sh           # Check invalid durations and failed loads without a cluster
bash tests/run_cli.sh             # Check separate terminal and LAN launch arguments
bash tests/cluster_cli.sh         # Test failover, benchmarks, and LB restart on ports 29310–29315
./scripts/check.sh                # Run Release, ASan/UBSan, and TSan builds and tests
```

To measure throughput on a running cluster that uses the default port, load 10,000 sample keys and run a five-second workload with four clients.

```bash
./build/kvbench fill --keys 10000 --clients 4
./build/kvbench load --keys 10000 --clients 4 --seconds 5
```

`kvbench load` requires a positive duration and a read fraction between 0 and 1. It exits with an error and skips CSV output if no request succeeds. For a partially successful run, check the reported error count.

`kvbench stale` samples every replica and `kvbench propagation` measures the time until all replicas receive each write. Both commands need at least one replica. Missing copies, failed RPCs, and timeouts stop the measurement so incomplete runs do not appear as successful samples.

## Limitations and troubleshooting

- **Stale reads and lost writes.** A replica may return an older value while an update is in flight. If the primary loses the update before replication, even a write acknowledged with `OK` can be lost.
- **Restarting a node clears its RAM.** The new process can forward requests when `READY`, but it must receive a verified copy before it can take over a previous slot. If the only remaining copy is on a paused node, the slot can return `SLOT_UNAVAILABLE` until that process resumes.
- **Leaving a cluster.** If a `DOWN` node still holds slots or may have the only remaining copy in RAM, `leave` refuses to stop it. Resume the original process and wait for recovery before retrying.
- **`BLOCKED`** means the coordinator could not read or save its metadata. The load balancer rejects requests and stops renewing leases. Correct the storage problem and restart the load balancer with the last valid metadata file. Keep the data nodes running.
- **`DEGRADED`** means at least one slot is unavailable or has fewer replicas than configured. Check the affected key with `locate` and inspect the logs in `.cluster/`.
- **`SLOT_UNAVAILABLE`** means the cluster has no valid source for that slot. If the processes are paused, use `resume` to bring them back. If all in-memory copies are gone, the cluster cannot reconstruct the data.
- **The load balancer is a single point of failure.** Clients need it to access the cluster. Run the same build on the load balancer and all data nodes.

## Source layout

| Component | Main files |
|---|---|
| CLI and benchmarks | [kv.cpp](src/kv.cpp), [kvbench.cpp](src/kvbench.cpp) |
| Load balancing and coordination | [lb.cpp](src/lb.cpp), [coordinator.cpp](src/coordinator.cpp) |
| Slot assignment and migration | [slot_map.cpp](src/slot_map.cpp), [migration.cpp](src/migration.cpp) |
| Storage, replication, and RPC | [node.cpp](src/node.cpp), [rpc.cpp](src/rpc.cpp) |
| Cluster management and tests | [cluster.sh](scripts/cluster.sh), [tests.cpp](tests/tests.cpp) |
