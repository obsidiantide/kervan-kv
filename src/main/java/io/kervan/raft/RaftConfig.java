package io.kervan.raft;

/**
 * Timing parameters. The paper suggests election timeouts of 150-300 ms with a
 * heartbeat interval well below the lower bound (5.2, 9.3).
 */
public record RaftConfig(long electionTimeoutMin, long electionTimeoutMax, long heartbeatInterval) {

    public static final RaftConfig DEFAULT = new RaftConfig(150, 300, 50);

    public RaftConfig {
        if (electionTimeoutMin <= 0 || electionTimeoutMax <= electionTimeoutMin) {
            throw new IllegalArgumentException("need 0 < electionTimeoutMin < electionTimeoutMax");
        }
        if (heartbeatInterval <= 0 || heartbeatInterval >= electionTimeoutMin) {
            throw new IllegalArgumentException("heartbeatInterval must be below electionTimeoutMin");
        }
    }
}
