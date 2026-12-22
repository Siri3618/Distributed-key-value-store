package server;

/**
 * Replication settings. All nodes in a cluster must use the same values.
 *
 * @param replicas    N: how many nodes store each key
 * @param writeQuorum W: how many replicas must confirm a write before the client gets OK
 * @param readQuorum  R: how many replicas must answer a read
 *
 * If R + W > N, every read contacts at least one replica that confirmed the latest acknowledged write.
 * Smaller quorums are faster and survive more failures, but reads may return old values.
 */
public record QuorumConfig(int replicas, int writeQuorum, int readQuorum) {

    public QuorumConfig {
        if (replicas < 1) {
            throw new IllegalArgumentException("replicas must be at least 1");
        }
        if (writeQuorum < 1 || writeQuorum > replicas || readQuorum < 1 || readQuorum > replicas) {
            throw new IllegalArgumentException("write and read quorum must be between 1 and replicas (" + replicas + ")");
        }
    }

    /** N copies with majority quorums, e.g. N=3, W=2, R=2. */
    public static QuorumConfig majority(int replicas) {
        return new QuorumConfig(replicas, replicas / 2 + 1, replicas / 2 + 1);
    }

    public boolean readsSeeLatestWrite() {
        return readQuorum + writeQuorum > replicas;
    }
}
