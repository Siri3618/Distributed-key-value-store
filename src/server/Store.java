package server;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Store is the in-memory engine storing key-value pairs.
 * 
 * Why ConcurrentHashMap is required:
 * 1. Thread Safety under Concurrency: Standard java.util.HashMap is not thread-safe. Concurrent writes 
 *    can cause internal structure corruption (e.g., circular linked lists, leading to infinite loops or 
 *    CPU spikes) and lost updates.
 * 2. High Throughput vs. synchronizedMap: Synchronized wrappers (Collections.synchronizedMap) lock the 
 *    entire map for every operation. This serializes all reads and writes, creating a severe bottleneck.
 * 3. Lock Striping & CAS: ConcurrentHashMap uses bucket-level locks and lock-free Read/Write operations 
 *    via Compare-And-Swap (CAS) instructions. This allows hundreds of threads to read and write to different
 *    partitions of the map concurrently without blocking.
 */
public class Store {
    private final ConcurrentHashMap<String, String> db = new ConcurrentHashMap<>();

    public void put(String key, String value) {
        db.put(key, value);
    }

    public String get(String key) {
        return db.get(key);
    }

    public boolean delete(String key) {
        return db.remove(key) != null;
    }

    public void clear() {
        db.clear();
    }

    public int size() {
        return db.size();
    }

    public ConcurrentHashMap<String, String> getRawData() {
        return db;
    }
}
