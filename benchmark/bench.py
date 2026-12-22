import bisect
import socket
import time
import concurrent.futures
import statistics

# Target cluster node address
NODE_PORT = 8001
ALL_PORTS = [8001, 8002, 8003]
NODE_IDS = ["node-1", "node-2", "node-3"] # Must match the IDs the nodes were started with

def send_cmd(port, command):
    """Sends a single TCP command to a node and returns the response."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(3.0)
            s.connect(("127.0.0.1", port))
            s.sendall((command + "\n").encode())
            response = s.recv(1024).decode().strip()
            return response
    except Exception as e:
        return f"ERROR: {e}"

def configure_cluster(vnodes):
    """Configures the virtual nodes count on all active nodes in the cluster."""
    print(f"\n[Config] Configuring cluster nodes with {vnodes} virtual nodes...")
    for port in ALL_PORTS:
        res = send_cmd(port, f"CONFIG_RING {vnodes}")
        print(f"  Node localhost:{port} -> {res}")

def calculate_percentile(data, percentile_val):
    if not data:
        return 0.0
    sorted_data = sorted(data)
    idx = (len(sorted_data) - 1) * (percentile_val / 100.0)
    floor_idx = int(idx)
    ceil_idx = min(floor_idx + 1, len(sorted_data) - 1)
    weight = idx - floor_idx
    return sorted_data[floor_idx] * (1 - weight) + sorted_data[ceil_idx] * weight

import threading

thread_local = threading.local()

def get_socket(port):
    if not hasattr(thread_local, "socket") or thread_local.socket is None:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(3.0)
        s.connect(("127.0.0.1", port))
        thread_local.socket = s
    return thread_local.socket

def close_socket():
    if hasattr(thread_local, "socket") and thread_local.socket is not None:
        try:
            thread_local.socket.close()
        except:
            pass
        thread_local.socket = None

def run_benchmark(num_requests, vnodes):
    """Runs concurrent PUT requests. Returns (p50, p95, p99) of the successful ones, in ms."""
    latencies = []
    failures = 0
    
    # Generate sequential keys and random-like values
    requests = [f"PUT key_{i} value_data_payload_for_key_{i}" for i in range(num_requests)]
    
    print(f"\n[Bench] Starting benchmark: {num_requests} requests with {vnodes} virtual nodes...")
    
    start_time = time.perf_counter()
    
    def send_request(cmd):
        ok = False
        req_start = time.perf_counter()
        try:
            s = get_socket(NODE_PORT)
            s.sendall((cmd + "\n").encode())
            response = s.recv(1024).decode().strip()
            ok = response == "OK"
            if not response:
                close_socket()
        except Exception as e:
            close_socket()
        req_end = time.perf_counter()
        time.sleep(0.05) # Think time: this caps the load at about 1000 req/s, it does not find the maximum
        return ok, req_end - req_start

    # 50 concurrent clients, each with its own connection
    with concurrent.futures.ThreadPoolExecutor(max_workers=50) as executor:
        # Submit all tasks
        futures = [executor.submit(send_request, cmd) for cmd in requests]
        
        # Gather results
        for future in concurrent.futures.as_completed(futures):
            ok, latency_sec = future.result()
            if ok:
                latencies.append(latency_sec * 1000.0) # Convert to milliseconds
            else:
                failures += 1

        # Clean up thread-local sockets
        cleanup_futures = [executor.submit(close_socket) for _ in range(50)]
        concurrent.futures.wait(cleanup_futures)

    total_time = time.perf_counter() - start_time
    
    # Calculate statistics
    p50 = calculate_percentile(latencies, 50)
    p95 = calculate_percentile(latencies, 95)
    p99 = calculate_percentile(latencies, 99)
    qps = len(latencies) / total_time
    
    print(f"[Results] Finished in {total_time:.2f}s | Throughput: {qps:.1f} req/s | Failed: {failures}")
    print(f"          P50 Latency: {p50:.2f} ms")
    print(f"          P95 Latency: {p95:.2f} ms")
    print(f"          P99 Latency: {p99:.2f} ms")
    
    return p50, p95, p99

def ring_hash(key):
    """Same hash as ConsistentHashRing.java: 64-bit FNV-1a plus the MurmurHash3 finalizer."""
    mask = 0xFFFFFFFFFFFFFFFF
    h = 0xCBF29CE484222325
    for byte in key.encode():
        h = ((h ^ byte) * 0x100000001B3) & mask
    h ^= h >> 33
    h = (h * 0xFF51AFD7ED558CCD) & mask
    h ^= h >> 33
    h = (h * 0xC4CEB9FE1A85EC53) & mask
    h ^= h >> 33
    return h - (1 << 64) if h >= (1 << 63) else h # signed, like a Java long

def estimate_key_distribution(vnodes, num_keys):
    """Rebuilds the hash ring in Python to show how evenly keys are spread."""
    ring = {}
    for node in NODE_IDS:
        for i in range(vnodes):
            ring.setdefault(ring_hash(f"{node}#{i}"), node)
    positions = sorted(ring)

    distribution = {node: 0 for node in NODE_IDS}
    for i in range(num_keys):
        index = bisect.bisect_left(positions, ring_hash(f"key_{i}")) % len(positions)
        distribution[ring[positions[index]]] += 1
    return distribution

def main():
    num_requests = 5000
    rounds = 3
    vnodes_runs = [10, 150]

    for vnodes in vnodes_runs:
        dist = estimate_key_distribution(vnodes, num_requests)
        shares = ", ".join(f"{node} {count / num_requests * 100:.1f}%" for node, count in dist.items())
        print(f"[Stats] Key share with {vnodes} virtual nodes: {shares}")

    # The first requests hit a cold JVM and are much slower. Measuring them would make whichever
    # configuration runs first look bad, so warm up first and alternate the order between rounds.
    print("\n[Warm-up] Results of this run are discarded")
    run_benchmark(num_requests, vnodes_runs[0])

    results = {vnodes: [] for vnodes in vnodes_runs}
    for round_number in range(rounds):
        order = vnodes_runs if round_number % 2 == 0 else vnodes_runs[::-1]
        for vnodes in order:
            configure_cluster(vnodes)
            time.sleep(1) # Let replication from the previous run finish
            results[vnodes].append(run_benchmark(num_requests, vnodes))

    print("\n====================================================")
    print(f"  LATENCY IN MS: median of {rounds} rounds (min - max)")
    print("====================================================")
    for vnodes in vnodes_runs:
        print(f"{vnodes} virtual nodes")
        for name, values in zip(("P50", "P95", "P99"), zip(*results[vnodes])):
            print(f"  {name}: {statistics.median(values):.2f} ({min(values):.2f} - {max(values):.2f})")

if __name__ == "__main__":
    main()
