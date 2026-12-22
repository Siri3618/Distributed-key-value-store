# Distributed Key-Value Store in Java

A distributed key-value store built from scratch on plain Java 21 sockets, with no runtime dependencies. It demonstrates request routing with consistent hashing, asynchronous replication, crash recovery with a checksummed write-ahead log (WAL), and heartbeat-based failure detection. It is a learning project; see [Known Limitations](#6-known-limitations) for what it does not do.

---

## 1. System Architecture

Below is the high-level architecture of the distributed key-value store:

```
                  +------------------+
                  |    KVClient /    |
                  |    Benchmark     |
                  +--------+---------+
                           |
                           | (TCP Connection)
                           v
                  +------------------+
                  |  KVNode (Proxy)  |
                  +--------+---------+
                           |
           +---------------+---------------+
           | (Hash Ring key routing proxy) |
           v                               v
+-----------------------+       +-----------------------+
|        KVNode-1       |       |        KVNode-2       |
|  (Responsible Node)   |       |  (Responsible Node)   |
+-----------+-----------+       +-----------+-----------+
| - Store (Memory)      |       | - Store (Memory)      |
| - WAL (Disk)          |       | - WAL (Disk)          |
| - Replicator          |<=====>| - Replicator          |
| - Heartbeat Monitor   | (TCP) | - Heartbeat Monitor   |
+-----------------------+       +-----------------------+
```

### Components:
1. **Client / Benchmark**: Communicates with the cluster using simple ASCII commands over TCP. The client can talk to *any* node (which acts as a coordinator/proxy).
2. **Consistent Hash Ring**: Placed locally on every node. Translates key strings into the ID of the responsible node.
3. **In-Memory Store**: A thread-safe wrapper around `ConcurrentHashMap<String, String>` that holds the data for low-latency reads.
4. **Write-Ahead Log (WAL)**: An append-only log on disk (`wal/node-<id>.log`). Every mutation is handed to the operating system before it is acknowledged, so it survives a crash of the node process (but not a power failure, as it is not fsynced). Each record has a CRC32 checksum.
5. **Replicator**: Propagates writes asynchronously to peer nodes to maintain eventual consistency without bottlenecking client requests.
6. **Heartbeat Monitor**: Performs background health checks on peers every 3 seconds and removes or re-adds them on the hash ring.

---

## 2. Distributed Operations Flow

### Request Routing & Write Flow (PUT)
1. **Client Request**: Client sends `PUT key value` to `KVNode-A`.
2. **Hash Mapping**: `KVNode-A` checks its local `ConsistentHashRing` to find the node responsible for `key`.
3. **Routing Execution**:
   - **Local Node**: If `KVNode-A` is responsible:
     - Under one write lock, so that all three steps see concurrent writes in the same order:
     - It appends the operation to the `WAL`.
     - It writes the key-value pair to its in-memory `Store`.
     - It queues asynchronous tasks in `Replicator` to send `REPLICATE key value` to peer nodes.
     - It returns `OK` to the client.
   - **Remote Node**: If `KVNode-B` is responsible:
     - `KVNode-A` acts as a proxy, forwarding `PUT key value` to `KVNode-B` over TCP.
     - `KVNode-B` writes to its local `WAL` & `Store`, starts replication, and returns `OK` to `KVNode-A`.
     - `KVNode-A` forwards the `OK` response back to the client.

### Replication Flow (Eventual Consistency)
```
[Client] ---> (PUT key val) ---> [Responsible Node]
                                         |
                                         | 1. Append WAL
                                         | 2. Update Store (Memory)
                                         | 3. Reply "OK" to Client
                                         v
                            [Asynchronous Replicator]
                             /                     \
        (REPLICATE key val) /                       \ (REPLICATE key val)
                           v                         v
                   [Peer Node 1]             [Peer Node 2]
```
Replication is **asynchronous** and **non-blocking**:
- The client receives an immediate response once the responsible node has logged the write locally.
- A background single-threaded Executor handles replication sequentially to guarantee FIFO order.
- Reads query a single node without strict quorum voting. This prioritizes *high availability* and *low latency* (AP in CAP theorem) at the expense of temporary stale reads during network partitions.

### Failure Handling & Recovery Flow
```
[Node 1] --(PING)--> [Node 3] (Fails)
[Node 1] --(PING)--> [Node 3] (Fails)
[Node 1] --(PING)--> [Node 3] (Fails) -> Mark DEAD, Remove Node 3 from Ring.
```
1. **Failure Detection**: Each node's `HeartbeatMonitor` sends `PING` to all peers every 3 seconds.
2. **Ring Mutation**: If a peer fails 3 consecutive pings, it is marked dead and removed from the active hash ring. Future requests for keys that would map to it are reassigned to the next node in the ring.
   Until then, requests for that node's keys return an error.
3. **Coordinator Label**: The active node with the lowest ID is logged as the coordinator. This is informational only: it has no special duties, and it is not leader election.
4. **Crash Recovery**: When the crashed node restarts:
   - It reads its WAL sequentially. An incomplete last record (the process died mid-write, before acknowledging) is cut off. A damaged record anywhere else stops startup, because skipping it would silently lose acknowledged data.
   - Replays mutations (`PUT`/`DELETE`) to restore the in-memory map to its exact state prior to the crash.
   - Rejoins the cluster; the other nodes detect the successful `PING`, reset failure counters, and re-add the node to their hash rings.
   - It does **not** yet receive the writes it missed while it was down (see [Known Limitations](#6-known-limitations)).

---

## 3. Consistent Hashing & Virtual Nodes

Consistent hashing decides which node owns (accepts writes for and serves) each key.

### The Ring Layout:
- Keys and nodes are both hashed to a position on a circular **64-bit** hash space (FNV-1a with the MurmurHash3 finalizer).
- The node responsible for a key is the first node found moving clockwise from the key's position.
- Every node builds its own copy of the ring, so the ring must depend only on the set of member IDs. It is keyed by node ID rather than address (`localhost` and `127.0.0.1` are the same machine but hash differently) and rebuilt from the sorted member set on every change.

### Virtual Nodes (VNodes):
- In a small cluster (e.g., 3 physical nodes), mapping nodes directly to the ring results in highly unbalanced partition ranges (e.g. Node-1 owns 60%, Node-2 owns 30%, Node-3 owns 10% of the space). This causes **hot partitioning**.
- To solve this, we define `V` virtual nodes per physical node (e.g. 150 vnodes).
- Each virtual node maps to a different location on the ring (using node ID + index as the key, e.g., `node-1#74`).
- This distributes the physical node's coverage evenly across the circle, so each physical node owns roughly 1/N of the keys. With 3 nodes and 5,000 keys, the shares are 42% / 20% / 37% with 10 vnodes and 31% / 37% / 32% with 150.

### Low Key Remapping on Node Scaling:
- In standard modulo hashing (`hash(key) % N`), adding a node changes the destination of almost every key.
- With consistent hashing, growing from N to N+1 nodes moves only about 1/(N+1) of the keys. Measured by `ConsistentHashRingTest` with 150 vnodes:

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
It compares 10 and 150 virtual nodes, after a warm-up and in alternating order, and counts failed requests separately. Example result (5,000 PUTs per round, 50 connections, about 960 req/s offered load, all three nodes on one Windows 11 machine), median of 3 rounds with the range in brackets:

| Virtual nodes | P50 (ms) | P95 (ms) | P99 (ms) |
| :--- | :--- | :--- | :--- |
| 10 | 0.54 (0.53 - 0.66) | 1.82 (1.70 - 1.93) | 3.42 (2.75 - 3.76) |
| 150 | 0.41 (0.39 - 0.66) | 1.83 (1.43 - 1.97) | 3.24 (2.55 - 3.50) |

The ranges overlap, so at this load the number of virtual nodes makes no measurable difference to latency. The benchmark does not measure maximum throughput.

---

## 5. System Tradeoffs & Design Decisions

| Tradeoff Metric | Implementation | Rationale |
| :--- | :--- | :--- |
| **Consistency vs Availability** | Eventual Consistency (AP) | Highly available: writes are acknowledged after the local log append, and replicas are updated in the background. Reads can be stale, and an acknowledged write can be lost if its node fails before replicating it. |
| **Concurrency Control** | `ConcurrentHashMap` for reads, one write lock | Reads never block. Writes are serialized so that the log, memory and replicas all apply them in the same order; the log is a single sequential file in any case. |
| **Thread Architecture** | One virtual thread per connection | Idle connections do not hold an OS thread. With the earlier fixed pool of 50, 50 idle clients blocked heartbeats and made a healthy node look dead. Tested with 600 open connections. |
| **Data Partitioning** | Consistent Hashing Ring | Minimizes ownership changes when a node joins or leaves, and spreads keys evenly using 150 virtual nodes per server. |

---

## 6. Known Limitations

- **Missed writes are not recovered.** If a peer is down, writes meant for it are dropped, and it serves stale values after it rejoins.
- **Every node stores every key.** The ring spreads requests, but adding nodes does not add storage capacity.
- **Conflicting writes during a failure or partition are not resolved.** Values carry no version, so replicas can stay different.
- **About 7 to 10 seconds of errors** for a failed node's keys, until it is marked dead.
- **The WAL is never compacted** and is not fsynced.
- **No authentication.** Internal commands such as `REPLICATE` and `CONFIG_RING` are accepted from any client.

---

## 7. Tests

| Test class | What it covers |
| :--- | :--- |
| `ConsistentHashRingTest` | Agreement regardless of join order, even key spread, how many keys move when nodes join or leave |
| `WALTest` | Recovery from a crash at every byte of the last record, detection of damaged records, reading older logs |
| `ClusterTest` | Real nodes over TCP: routing, replica convergence under concurrent writes, 600 idle connections, node failure, restart after contended writes |
