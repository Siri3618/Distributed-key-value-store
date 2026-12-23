package server;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Store is the in-memory engine holding the newest known version of each key, including tombstones.
 *
 * ConcurrentHashMap.merge compares and replaces a key atomically, without locking the whole map. Since the
 * higher version always wins, applying the same writes in any order, or more than once, gives the same
 * result. That is why log replay, retries, hints and read repair can all use this one method safely.
 */
public class Store {
    private final ConcurrentHashMap<String, VersionedValue> db = new ConcurrentHashMap<>();

    /** Stores the value unless a newer version is present. Returns the version that is now stored. */
    public VersionedValue apply(String key, VersionedValue value) {
        return db.merge(key, value, VersionedValue::newest);
    }

    /** Returns the stored version, which may be a tombstone, or null if the key was never written. */
    public VersionedValue get(String key) {
        return db.get(key);
    }

    public Map<String, VersionedValue> snapshot() {
        return Map.copyOf(db);
    }
}
