"""
Measures PUT and GET latency of a running cluster.

To compare quorum settings, start all nodes with other options (for example --write-quorum=1
--read-quorum=1) and run this again.
"""
import socket
import statistics
import threading
import time

PORTS = [8001, 8002, 8003]
CLIENTS = 50 # Each client keeps one connection open and waits for each answer
REQUESTS_PER_CLIENT = 60
ROUNDS = 3
THINK_TIME = 0.05 # Caps the load at about 1000 req/s. This measures latency, not maximum throughput.

def percentile(sorted_data, percent):
    index = (len(sorted_data) - 1) * percent / 100
    lower = int(index)
    upper = min(lower + 1, len(sorted_data) - 1)
    return sorted_data[lower] + (sorted_data[upper] - sorted_data[lower]) * (index - lower)

def run_client(client, command, latencies, failures):
    with socket.create_connection(("127.0.0.1", PORTS[client % len(PORTS)]), timeout=5) as s:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        reader = s.makefile(encoding="utf-8", newline="\n")
        for i in range(REQUESTS_PER_CLIENT):
            line = command(f"key_{client}_{i}")
            start = time.perf_counter()
            s.sendall((line + "\n").encode())
            response = reader.readline().strip()
            elapsed = time.perf_counter() - start
            if response == "OK" or response.startswith("VALUE "):
                latencies.append(elapsed * 1000)
            else:
                failures.append(response)
            time.sleep(THINK_TIME)

def run_round(command):
    """Runs all clients at the same time. Returns (p50, p95, p99) in ms and the number of failed requests."""
    latencies, failures = [], []
    threads = [threading.Thread(target=run_client, args=(client, command, latencies, failures))
               for client in range(CLIENTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    # Anything missing (e.g. a dropped connection) counts as failed, not only error responses
    failed = CLIENTS * REQUESTS_PER_CLIENT - len(latencies)
    if not latencies:
        raise SystemExit(f"All requests failed, for example: {failures[:1]}")
    latencies.sort()
    return [percentile(latencies, p) for p in (50, 95, 99)], failed

def main():
    operations = {
        "PUT": lambda key: f"PUT {key} value_data_payload_for_{key}",
        "GET": lambda key: f"GET {key}",
    }
    # The first requests hit a cold JVM and are much slower, so this round is discarded
    print("Warming up...")
    for command in operations.values():
        run_round(command)

    results = {name: [] for name in operations}
    total_failed = 0
    for round_number in range(ROUNDS):
        for name, command in operations.items():
            latencies, failed = run_round(command)
            results[name].append(latencies)
            total_failed += failed

    print(f"\nLatency in ms: median of {ROUNDS} rounds (min - max), {CLIENTS * REQUESTS_PER_CLIENT} requests per round")
    for name, rounds in results.items():
        for label, values in zip(("P50", "P95", "P99"), zip(*rounds)):
            print(f"  {name} {label}: {statistics.median(values):.2f} ({min(values):.2f} - {max(values):.2f})")
    print(f"Failed requests: {total_failed}")

if __name__ == "__main__":
    main()
