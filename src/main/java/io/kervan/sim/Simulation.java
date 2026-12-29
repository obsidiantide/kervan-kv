package io.kervan.sim;

import io.kervan.raft.Scheduler;
import java.util.ArrayList;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.function.BooleanSupplier;

/**
 * A discrete event simulation: a virtual clock and a queue of timed tasks run one
 * at a time. Ties in time are broken by insertion order, and all randomness comes
 * from one seeded {@link Random}, so a run is a pure function of its seed.
 */
public final class Simulation implements Scheduler {

    private record Event(long time, long seq, Runnable task) {
    }

    private final PriorityQueue<Event> queue = new PriorityQueue<>((a, b) -> a.time != b.time
            ? Long.compare(a.time, b.time)
            : Long.compare(a.seq, b.seq));
    private final Random random;
    private final List<Runnable> afterEach = new ArrayList<>();
    private long now;
    private long seq;

    public Simulation(long seed) {
        this.random = new Random(seed);
    }

    public Random random() {
        return random;
    }

    @Override
    public long now() {
        return now;
    }

    @Override
    public Cancellable schedule(long delayMillis, Runnable task) {
        if (delayMillis < 0) {
            throw new IllegalArgumentException("negative delay " + delayMillis);
        }
        var cancelled = new boolean[1];
        queue.add(new Event(now + delayMillis, seq++, () -> {
            if (!cancelled[0]) {
                task.run();
            }
        }));
        return () -> cancelled[0] = true;
    }

    /** Registers a check that runs after every event, for invariants. */
    public void afterEach(Runnable check) {
        afterEach.add(check);
    }

    /** Runs events until the clock would pass {@code now() + millis}. */
    public void runFor(long millis) {
        long deadline = now + millis;
        while (!queue.isEmpty() && queue.peek().time <= deadline) {
            step();
        }
        now = deadline;
    }

    /**
     * Runs events until {@code condition} holds or {@code maxMillis} pass.
     * Returns whether the condition was met.
     */
    public boolean runUntil(BooleanSupplier condition, long maxMillis) {
        long deadline = now + maxMillis;
        while (!condition.getAsBoolean()) {
            if (queue.isEmpty() || queue.peek().time > deadline) {
                now = deadline;
                return false;
            }
            step();
        }
        return true;
    }

    private void step() {
        Event event = queue.poll();
        now = event.time;
        event.task.run();
        for (Runnable check : afterEach) {
            check.run();
        }
    }
}
