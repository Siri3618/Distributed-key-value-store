import socket
import time
import concurrent.futures
import statistics
import sys

# Target cluster node address
NODE_PORT = 8001
ALL_PORTS = [8001, 8002, 8003]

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
    """Runs concurrent PUT requests and measures latencies."""
    latencies = []
    
    # Generate sequential keys and random-like values
    requests = [f"PUT key_{i} value_data_payload_for_key_{i}" for i in range(num_requests)]
    
    print(f"\n[Bench] Starting benchmark: {num_requests} requests with {vnodes} virtual nodes...")
    
    start_time = time.perf_counter()
    
    def send_request(cmd):
        req_start = time.perf_counter()
        try:
            s = get_socket(NODE_PORT)
            s.sendall((cmd + "\n").encode())
            response = s.recv(1024).decode().strip()
            if not response:
                close_socket()
        except Exception as e:
            close_socket()
        req_end = time.perf_counter()
        time.sleep(0.05) # 50ms breather
        return req_end - req_start

    # Use 50 concurrent worker threads to simulate 500+ connection requests
    with concurrent.futures.ThreadPoolExecutor(max_workers=50) as executor:
        # Submit all tasks
        futures = [executor.submit(send_request, cmd) for cmd in requests]
        
        # Gather results
        for future in concurrent.futures.as_completed(futures):
            try:
                latency_sec = future.result()
                latencies.append(latency_sec * 1000.0) # Convert to milliseconds
            except Exception as e:
                print(f"Request failed: {e}")

        # Clean up thread-local sockets
        cleanup_futures = [executor.submit(close_socket) for _ in range(50)]
        concurrent.futures.wait(cleanup_futures)

    total_time = time.perf_counter() - start_time
    
    # Calculate statistics
    p50 = calculate_percentile(latencies, 50)
    p95 = calculate_percentile(latencies, 95)
    p99 = calculate_percentile(latencies, 99)
    qps = len(latencies) / total_time
    
    print(f"[Results] Finished in {total_time:.2f}s | Throughput: {qps:.1f} req/s")
    print(f"          P50 Latency: {p50:.2f} ms")
    print(f"          P95 Latency: {p95:.2f} ms")
    print(f"          P99 Latency: {p99:.2f} ms")
    
    return p50, p95, p99

def estimate_key_distribution(vnodes, num_requests):
    """
    Simulates Consistent Hashing in Python to demonstrate key distribution balance.
    Matches FNV-1a and % 360 ring logic.
    """
    def fnv1a_360(key):
        fnv_prime = 16777619
        hash_val = -2128831035
        for char in key:
            hash_val ^= ord(char)
            hash_val *= fnv_prime
        return abs(hash_val) % 360

    # Build the ring
    ring = {}
    nodes = [f"127.0.0.1:{port}" for port in ALL_PORTS]
    for node in nodes:
        for i in range(vnodes):
            h = fnv1a_360(f"{node}#{i}")
            ring[h] = node

    sorted_keys = sorted(ring.keys())
    if not sorted_keys:
        return {}

    def get_node(key):
        h = fnv1a_360(key)
        # Find ceiling key
        for slot in sorted_keys:
            if slot >= h:
                return ring[slot]
        return ring[sorted_keys[0]]

    # Map keys
    distribution = {node: 0 for node in nodes}
    for i in range(num_requests):
        node = get_node(f"key_{i}")
        distribution[node] += 1

    return distribution

def main():
    print("====================================================")
    # Target requests
    requests_counts = [1000, 5000]
    
    # We run for 10 vnodes vs 150 vnodes
    vnodes_runs = [10, 150]
    
    results = {}
    
    for vnodes in vnodes_runs:
        configure_cluster(vnodes)
        
        # Get and display distribution estimate
        dist = estimate_key_distribution(vnodes, 1000)
        print(f"[Stats] Key Distribution Estimate (for 1000 keys):")
        for node, count in dist.items():
            percentage = (count / 1000) * 100
            print(f"  Node {node} -> {count} keys ({percentage:.1f}%)")
            
        results[vnodes] = {}
        for count in requests_counts:
            # Let the cluster stabilize/flush files slightly
            time.sleep(1)
            p50, p95, p99 = run_benchmark(num_requests=count, vnodes=vnodes)
            results[vnodes][count] = (p50, p95, p99)

    print("\n====================================================")
    print("                BENCHMARK COMPARISON                ")
    print("====================================================")
    for count in requests_counts:
        p99_10 = results[10][count][2]
        p99_150 = results[150][count][2]
        reduction = ((p99_10 - p99_150) / p99_10) * 100 if p99_10 > 0 else 0
        
        print(f"Requests: {count}")
        print(f"  10  Virtual Nodes P99: {p99_10:.2f} ms")
        print(f"  150 Virtual Nodes P99: {p99_150:.2f} ms")
        print(f"  Tail Latency (P99) Reduction: {reduction:.1f}%")
        print("-" * 30)

if __name__ == "__main__":
    main()
