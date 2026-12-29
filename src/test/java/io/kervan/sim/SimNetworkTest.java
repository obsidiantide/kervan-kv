package io.kervan.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.kervan.raft.Message;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SimNetworkTest {

    private record Delivery(String from, String to, long at, long term) {
    }

    private static final List<String> NODES = List.of("a", "b", "c");

    /** Three nodes that record every message they receive. */
    private static final class Harness {

        final Simulation sim;
        final SimNetwork network;
        final List<Delivery> received = new ArrayList<>();

        Harness(long seed) {
            sim = new Simulation(seed);
            network = new SimNetwork(sim);
            for (String id : NODES) {
                network.register(id, m -> received.add(new Delivery(m.from(), id, sim.now(), m.term())));
            }
        }

        void send(String from, String to, long term) {
            network.transport(from).send(to, new Message.VoteReply(term, from, false));
        }
    }

    private final Harness harness = new Harness(3);
    private final Simulation sim = harness.sim;
    private final SimNetwork network = harness.network;
    private final List<Delivery> received = harness.received;

    private void send(String from, String to, long term) {
        harness.send(from, to, term);
    }

    @Test
    void deliversWithinDelayRange() {
        network.setDelay(5, 15);
        for (int i = 0; i < 200; i++) {
            send("a", "b", i);
        }
        sim.runFor(15);
        assertEquals(200, received.size());
        assertEquals(0, network.dropped());
        assertTrue(received.stream().allMatch(d -> d.at() >= 5 && d.at() <= 15));
    }

    @Test
    void reordersMessages() {
        network.setDelay(1, 50);
        for (int i = 0; i < 50; i++) {
            send("a", "b", i);
        }
        sim.runFor(100);
        var terms = received.stream().map(Delivery::term).toList();
        assertNotEquals(terms.stream().sorted().toList(), terms);
    }

    @Test
    void dropRateIsRoughlyHonoured() {
        network.setDropRate(0.3);
        for (int i = 0; i < 10_000; i++) {
            send("a", "b", i);
        }
        sim.runFor(100);
        assertEquals(10_000, received.size() + network.dropped());
        assertTrue(network.dropped() > 2_700 && network.dropped() < 3_300, "dropped " + network.dropped());
    }

    @Test
    void partitionCutsBothDirectionsUntilHealed() {
        network.partition(Set.of("a"), Set.of("b", "c"));
        send("a", "b", 1);
        send("b", "a", 1);
        send("b", "c", 1);
        sim.runFor(100);
        assertEquals(1, received.size());
        assertEquals("c", received.getFirst().to());
        network.heal();
        send("a", "b", 2);
        sim.runFor(100);
        assertEquals(2, received.size());
    }

    @Test
    void partitionLosesMessagesInFlight() {
        network.setDelay(10, 10);
        send("a", "b", 1);
        sim.runFor(5);
        network.isolate("b");
        sim.runFor(100);
        assertEquals(List.of(), received);
        assertEquals(1, network.dropped());
    }

    @Test
    void unregisteredNodeReceivesNothing() {
        network.unregister("c");
        send("a", "c", 1);
        sim.runFor(100);
        assertEquals(List.of(), received);
    }

    @Test
    void sameSeedSameDeliveries() {
        assertEquals(run(42), run(42));
        assertNotEquals(run(42), run(43));
    }

    private static List<Delivery> run(long seed) {
        var test = new Harness(seed);
        test.network.setDropRate(0.2);
        test.network.setDelay(1, 40);
        for (int i = 0; i < 100; i++) {
            test.send(NODES.get(i % 3), NODES.get((i + 1) % 3), i);
        }
        test.sim.runFor(1_000);
        return test.received;
    }
}
