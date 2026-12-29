package io.kervan.raft;

import java.util.Random;

/**
 * Fires when a node has heard nothing from a leader or candidate for a random time
 * in {@code [electionTimeoutMin, electionTimeoutMax)}. The randomness is what keeps
 * split votes rare: usually one node times out first and wins before the others
 * wake up (5.2).
 */
final class ElectionTimer {

    private final Scheduler scheduler;
    private final Random random;
    private final RaftConfig config;
    private final Runnable onTimeout;
    private Scheduler.Cancellable pending;

    ElectionTimer(Scheduler scheduler, Random random, RaftConfig config, Runnable onTimeout) {
        this.scheduler = scheduler;
        this.random = random;
        this.config = config;
        this.onTimeout = onTimeout;
    }

    void reset() {
        stop();
        long timeout = config.electionTimeoutMin()
                + random.nextLong(config.electionTimeoutMax() - config.electionTimeoutMin());
        pending = scheduler.schedule(timeout, () -> {
            pending = null;
            onTimeout.run();
        });
    }

    void stop() {
        if (pending != null) {
            pending.cancel();
            pending = null;
        }
    }
}
