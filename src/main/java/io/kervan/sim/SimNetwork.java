package io.kervan.sim;

import io.kervan.raft.Message;
import io.kervan.raft.Transport;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * An unreliable in-process network. Each message is dropped with probability
 * {@code dropRate}, otherwise delivered after a uniform delay in
 * {@code [minDelay, maxDelay]}, so messages also overtake each other. Links can be
 * cut by partitions; a link is checked both when a message is sent and when it
 * arrives, so a partition also loses messages that were in flight.
 */
public final class SimNetwork {

    private final Simulation sim;
    private final Map<String, Consumer<Message>> handlers = new HashMap<>();
    private final Map<String, Integer> group = new HashMap<>();
    private final Set<String> isolated = new HashSet<>();
    private double dropRate;
    private long minDelay = 1;
    private long maxDelay = 10;
    private long delivered;
    private long dropped;

    public SimNetwork(Simulation sim) {
        this.sim = sim;
    }

    /** Attaches a node; messages to it go to {@code handler}. Replaces any earlier handler. */
    public void register(String id, Consumer<Message> handler) {
        handlers.put(id, handler);
    }

    /** Detaches a node, as if its process had stopped. Messages to it are lost. */
    public void unregister(String id) {
        handlers.remove(id);
    }

    public Transport transport(String from) {
        return (to, message) -> send(from, to, message);
    }

    public void setDropRate(double dropRate) {
        if (dropRate < 0 || dropRate > 1) {
            throw new IllegalArgumentException("drop rate " + dropRate);
        }
        this.dropRate = dropRate;
    }

    public void setDelay(long minDelay, long maxDelay) {
        if (minDelay < 0 || maxDelay < minDelay) {
            throw new IllegalArgumentException("delay range " + minDelay + ".." + maxDelay);
        }
        this.minDelay = minDelay;
        this.maxDelay = maxDelay;
    }

    /** Splits the nodes into groups that can only talk inside themselves. Unlisted nodes join group 0. */
    @SafeVarargs
    public final void partition(Set<String>... groups) {
        group.clear();
        for (int i = 0; i < groups.length; i++) {
            for (String id : groups[i]) {
                group.put(id, i);
            }
        }
    }

    /** Cuts every link of one node, in both directions. */
    public void isolate(String id) {
        isolated.add(id);
    }

    /** Restores all links. */
    public void heal() {
        group.clear();
        isolated.clear();
    }

    public boolean connected(String a, String b) {
        if (a.equals(b)) {
            return true;
        }
        return !isolated.contains(a) && !isolated.contains(b)
                && group.getOrDefault(a, 0).equals(group.getOrDefault(b, 0));
    }

    public long delivered() {
        return delivered;
    }

    public long dropped() {
        return dropped;
    }

    private void send(String from, String to, Message message) {
        if (!connected(from, to) || sim.random().nextDouble() < dropRate) {
            dropped++;
            return;
        }
        long delay = minDelay + sim.random().nextLong(maxDelay - minDelay + 1);
        sim.schedule(delay, () -> {
            Consumer<Message> handler = handlers.get(to);
            if (handler == null || !connected(from, to)) {
                dropped++;
                return;
            }
            delivered++;
            handler.accept(message);
        });
    }
}
