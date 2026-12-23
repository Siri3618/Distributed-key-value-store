# Distributed Key-Value Store in Java

A distributed key-value store built from scratch on plain Java 21 sockets, with no runtime dependencies. It follows the design of Dynamo and Cassandra: consistent hashing, N replicas per key, tunable read and write quorums, hinted handoff and read repair. Each node recovers from a crash with a checksummed write-ahead log (WAL).

With the default settings (N=3, W=2, R=2), any single node can crash without a request to the other nodes failing and without losing an acknowledged write. It is a learning project; see [Known Limitations](#6-known-limitations) for what it does not do.

---

## 1. System Architecture

```
                      Client
                        |  PUT / GET / DELETE to any node (TCP)
                        v
              +-------------------+
              |   Coordinator     |  finds the key's N replicas on the hash ring,
              |  (on every node)  |  asks all of them in parallel
              +---------+---------+
                        |  REPLICA_PUT / REPLICA_GET / REPLICA_DELETE (TCP)
          +-------------+-------------+
          v             v             v
     +---------+   +---------+   +---------+
     | node-1  |   | node-2  |   | node-3  |   each node: WAL (disk) + Store (memory)
     +---------+   +---------+   +---------+
```

### Components:
1. **`Coordinator`**: Executes a client request against the replicas. Every node has one, so clients can talk to any node.
2. **`ConsistentHashRing`**: Tells which N nodes store a key. Every node builds the same ring from the member list.
3. **`Store`** and **`VersionedValue`**: The in-memory map. Every value carries the version of the write that produced it, and the higher version always wins.
4. **`WAL`**: An append-only log on disk (`wal/node-<id>.log`). Every write is handed to the operating system before it is confirmed, so it survives a crash of the node process (but not a power failure, as it is not fsynced). Each record has a CRC32 checksum.
5. **`HintedHandoff`**: Remembers writes that a replica missed and delivers them when it is back.
6. **`HeartbeatMonitor`**: Pings peers every 3 seconds, so that requests can skip nodes that are known to be down.

---

## 2. Distributed Operations Flow

### Write (PUT)
1. The client sends `PUT key value` to any node, which becomes the coordinator of this request.
2. The coordinator stamps the write with a version: a timestamp plus its node ID.
3. It sends the write to all N replicas in parallel. Each replica appends it to its WAL, then updates its memory.
4. After **W** confirmations the client gets `OK`. The remaining replicas finish in the background.

If a replica reports that it already has a *newer* version, the coordinator repeats the write once with a higher version. This prevents a later write from being ignored because an earlier one was stamped by a node whose clock is ahead.

### Read (GET)
1. The coordinator asks all N replicas in parallel and waits for **R** answers.
2. It returns the value with the highest version. Because R + W > N, at least one of the answers comes from a replica that confirmed the latest acknowledged write.
3. **Read repair**: in the background, replicas that returned an older version are sent the newest one.

### Delete
A delete is a write of a *tombstone*, a version without a value. If the key were simply removed, a replica that missed the delete would bring it back.

### What happens when a node fails
1. Requests keep working immediately. The other replicas are already being asked, so nothing waits for failure detection.
2. Each coordinator keeps the writes the failed node missed as hints, only the newest version per key.
3. After 3 missed pings the node is marked dead. Requests skip it, unless they cannot reach a quorum without it: the mark can be a few seconds out of date, and a node that has just restarted counts again immediately. It keeps its place on the ring, because it still owns its data.
4. When it restarts, it replays its WAL. An incomplete last record (the process died mid-write, before confirming) is cut off. A damaged record anywhere else stops startup, because skipping it would silently lose data.
5. The hints are delivered within a few seconds. If the hints were lost because their coordinator crashed too, read repair fixes each key when it is next read. Until then, quorum reads still return the current value.
6. If fewer than W (or R) replicas are reachable, the request fails with an error instead of returning something that may be wrong.

---

## 3. Consistent Hashing & Virtual Nodes

Consistent hashing decides which nodes store each key.

### The Ring Layout:
- Keys and nodes are both hashed to a position on a circular **64-bit** hash space (FNV-1a with the MurmurHash3 finalizer).
- A key is stored on the first N *different* nodes found moving clockwise from the key's position.
- Every node builds its own copy of the ring, so the ring must depend only on the set of member IDs. It is keyed by node ID rather than address (`localhost` and `127.0.0.1` are the same machine but hash differently) and rebuilt from the sorted member set on every change.

### Virtual Nodes (VNodes):
- In a small cluster (e.g., 3 physical nodes), mapping nodes directly to the ring results in highly unbalanced partition ranges (e.g. Node-1 owns 60%, Node-2 owns 30%, Node-3 owns 10% of the space). This causes **hot partitioning**.
- To solve this, we define `V` virtual nodes per physical node (e.g. 150 vnodes).
- Each virtual node maps to a different location on the ring (using node ID + index as the key, e.g., `node-1#74`).
- This distributes the physical node's coverage evenly across the circle, so each node comes first for a similar share of the keys. With 3 nodes and 5,000 keys, the shares are 42% / 20% / 37% with 10 vnodes and 31% / 37% / 32% with 150.

### Low Key Remapping on Node Scaling:
- In standard modulo hashing (`hash(key) % N`), adding a node changes the destination of almost every key.
- With consistent hashing, growing from M to M+1 nodes moves only about 1/(M+1) of the keys to a new first node. Measured by `ConsistentHashRingTest` with 150 vnodes:

| Cluster growth | Keys moved | Ideal |
| :--- | :--- | :--- |
| 3 to 4 nodes | 21.2% | 25.0% |
| 20 to 21 nodes | 4.5% | 4.8% |

---

## 4. How to Build and Run

### Prerequisites
- Java JDK 21 or higher
- Maven 3.9+
- Python 3.8+ (for running the benchmark)

### Step 1: Build and Test
From the project root directory, run:
```powershell
mvn verify
```
This compiles to `target/classes` and runs the tests. To compile without running them, use `mvn compile`.

### Step 2: Launch the 3-Node Cluster
Open three separate terminals (or run as background processes) and start the nodes:

**Terminal 1 (Node 1):**
```powershell
java -cp target/classes server.KVNode node-1 8001 node-2:localhost:8002 node-3:localhost:8003
```

**Terminal 2 (Node 2):**
```powershell
java -cp target/classes server.KVNode node-2 8002 node-1:localhost:8001 node-3:localhost:8003
```

**Terminal 3 (Node 3):**
```powershell
java -cp target/classes server.KVNode node-3 8003 node-1:localhost:8001 node-2:localhost:8002
```

Options, which must be the same on every node:

| Option | Default | Meaning |
| :--- | :--- | :--- |
| `--replicas=N` | 3, or the number of nodes if fewer | Nodes that store each key |
| `--write-quorum=W` | Majority of N | Confirmations needed for a write |
| `--read-quorum=R` | Majority of N | Answers needed for a read |

### Step 3: Run the Interactive Client CLI
You can connect the client to any running node in the cluster (e.g., Node 1 at port 8001):
```powershell
java -cp target/classes client.KVClient localhost 8001
```
Inside the interactive CLI, you can run CRUD operations:
```text
kv-store> PUT name Alex
OK
kv-store> GET name
VALUE Alex
kv-store> DELETE name
OK
kv-store> GET name
NOT_FOUND
```

### Step 4: Run the Benchmark
With the three nodes running:
```powershell
python benchmark/bench.py
```
Example results: 50 connections spread over the nodes, about 1,000 req/s offered load, all three nodes on one Windows 11 machine. Median of 3 rounds of 3,000 requests, range in brackets, in ms. No request failed.

| N=3 | PUT P50 | PUT P99 | GET P50 | GET P99 |
| :--- | :--- | :--- | :--- | :--- |
| W=1, R=1 | 0.59 (0.58 - 0.75) | 1.89 (1.59 - 2.10) | 0.53 (0.42 - 0.61) | 1.75 (1.52 - 3.53) |
| W=2, R=2 (default) | 0.94 (0.91 - 1.24) | 3.49 (3.48 - 4.63) | 1.04 (1.03 - 1.06) | 2.72 (2.44 - 2.90) |
| W=3, R=3 | 1.05 (1.04 - 1.25) | 3.15 (2.89 - 3.60) | 1.15 (0.75 - 1.16) | 2.93 (1.92 - 4.88) |

Waiting for a quorum costs about half a millisecond at the median. W=1, R=1 is faster, but reads can return old values. W=3, R=3 is not measurably slower than the default here, because all replicas share one machine, but it fails as soon as one node is down. Between real machines, network latency would dominate these numbers. The benchmark does not measure maximum throughput.

--- | :--- | :--- | :--- |
| 10 | 0.54 (0.53 - 0.66) | 1.82 (1.70 - 1.93) | 3.42 (2.75 - 3.76) |
| 150 | 0.41 (0.39 - 0.66) | 1.83 (1.43 - 1.97) | 3.24 (2.55 - 3.50) |

The ranges overlap, so at this load the number of virtual nodes makes no measurable difference to latency. The benchmark does not measure maximum throughput.

---

## 5. System Tradeoffs & Design Decisions

| Tradeoff Metric | Implementation | Rationale |
| :--- | :--- | :--- |
| **Consistency vs Availability** | Tunable quorums, majority by default | One of three replicas can fail without errors, and reads see the latest acknowledged write. With two down, requests fail rather than return doubtful data. No leader is needed, so there is no election pause. |
| **Conflict Resolution** | Last write wins, by version | Simple, and all replicas always reach the same result. Of two concurrent writes to one key, one is dropped. Keeping both (vector clocks) would push merging onto the client. |
| **Concurrency Control** | `ConcurrentHashMap` and versions, no write lock | Applying writes in any order, or twice, gives the same result. So retries, hints, repair and log replay are all safe without extra coordination. |
| **Thread Architecture** | One virtual thread per connection | Idle connections do not hold an OS thread. With the earlier fixed pool of 50, 50 idle clients blocked heartbeats and made a healthy node look dead. Tested with 600 open connections. |
| **Data Partitioning** | Consistent Hashing Ring | Spreads keys evenly using 150 virtual nodes per server, and would move few keys if the cluster grew. |

---

## 6. Known Limitations

- **Fixed membership.** Adding or removing nodes means restarting the cluster, and existing data is not moved to new owners.
- **Not linearizable.** Reads see the latest *acknowledged* write, but while writes to the same key are in progress, clients may briefly see them in different orders. There are no transactions or compare-and-set.
- **A failed write is not rolled back.** `ERROR` means the quorum did not confirm in time. The write may still become visible later.
- **Hints are kept in memory.** If they are lost, a key that is never read stays out of date on the replica that missed it. Fixing that needs a background comparison of replicas (e.g. Merkle trees).
- **Tombstones are never removed**, so deleted keys keep using a little memory.
- **The WAL is never compacted** and is not fsynced.
- **No authentication.** Internal commands such as `REPLICA_PUT` are accepted from any client.

---

## 7. Tests

| Test class | What it covers |
| :--- | :--- |
| `ConsistentHashRingTest` | Agreement regardless of join order, even key spread, replica choice, how many keys move when a node joins |
| `WALTest` | Recovery from a crash at every byte of the last record, detection of damaged records, reading older logs |
| `ConnectionPoolTest` | Reconnecting after a peer restarted |
| `ClusterTest` | Real nodes over TCP: replica placement, convergence under concurrent writes, quorum loss, hinted handoff, read repair, clock differences, 600 idle connections |
| `NodeCrashTest` | Kills node processes while clients are writing, and checks that no acknowledged write is lost |
