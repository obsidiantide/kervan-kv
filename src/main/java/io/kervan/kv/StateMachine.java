package io.kervan.kv;

/**
 * The deterministic part of the replicated service. Raft decides the order of
 * commands; every replica applies the same committed commands in the same order
 * and so ends up in the same state.
 */
public interface StateMachine {

    /**
     * Applies the command stored at {@code index} of the log. Indexes must arrive
     * in order without gaps, starting at {@code lastApplied() + 1}.
     */
    Result apply(long index, Command command);

    /** Index of the last applied log entry, 0 if none. */
    long lastApplied();
}
