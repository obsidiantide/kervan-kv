package io.kervan.raft;

/**
 * Time as Raft sees it. Nodes never read the wall clock or start threads; they ask
 * the scheduler to call them back. In tests the scheduler is a discrete event
 * simulation, which makes every run reproducible from its seed.
 */
public interface Scheduler {

    /** Current time in milliseconds. Only differences are meaningful. */
    long now();

    /** Runs {@code task} after {@code delayMillis}, unless cancelled first. */
    Cancellable schedule(long delayMillis, Runnable task);

    interface Cancellable {
        void cancel();
    }
}
