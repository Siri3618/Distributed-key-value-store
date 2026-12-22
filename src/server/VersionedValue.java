package server;

/**
 * A value together with the version of the write that produced it.
 *
 * Replicas receive writes in different orders, so arrival order cannot decide which value is current.
 * Every write is stamped once, by the node that coordinates it, and the higher version always wins
 * ("last write wins"). The node ID breaks ties, so all replicas make the same choice.
 *
 * A null value is a tombstone: it records that the key was deleted. If deletes simply removed the key, a
 * replica that missed the delete would look like the only one with data, and the key would come back.
 */
public record VersionedValue(long timestamp, String nodeId, String value) {

    public boolean isDeleted() {
        return value == null;
    }

    public boolean isNewerThan(VersionedValue other) {
        if (other == null) return true;
        if (timestamp != other.timestamp) return timestamp > other.timestamp;
        return nodeId.compareTo(other.nodeId) > 0;
    }

    /** Returns the newer of two values, either of which may be null. */
    public static VersionedValue newest(VersionedValue a, VersionedValue b) {
        if (a == null) return b;
        return b != null && b.isNewerThan(a) ? b : a;
    }
}
