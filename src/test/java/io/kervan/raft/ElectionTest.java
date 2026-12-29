package io.kervan.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ElectionTest {

    @Test
    void singleNodeLeadsAlone() {
        var cluster = new SimCluster(1, 1);
        assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 1_000));
        assertEquals(1, cluster.node("n1").currentTerm());
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5, 7})
    void reliableClusterElectsOneLeaderAndKeepsIt(int size) {
        for (long seed = 1; seed <= 30; seed++) {
            var cluster = new SimCluster(size, seed);
            assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 2_000), "seed " + seed);
            RaftNode leader = cluster.leaders().getFirst();
            long term = leader.currentTerm();
            cluster.sim.runFor(10_000);
            assertEquals(List.of(leader), cluster.leaders(), "seed " + seed);
            assertEquals(term, leader.currentTerm(), "leader lost its term, seed " + seed);
        }
    }

    @Test
    void sameSeedGivesSameElection() {
        assertEquals(electionTrace(99), electionTrace(99));
        assertNotEquals(electionTrace(99), electionTrace(100));
    }

    private static List<String> electionTrace(long seed) {
        var cluster = new SimCluster(5, seed);
        cluster.network.setDropRate(0.1);
        cluster.network.setDelay(1, 30);
        var trace = new ArrayList<String>();
        for (int i = 0; i < 20; i++) {
            cluster.sim.runFor(250);
            if (i == 8) {
                cluster.crash(cluster.newestLeader().map(RaftNode::id).orElse("n1"));
            }
            trace.add(cluster.sim.now() + ":" + cluster.newestLeader()
                    .map(n -> n.id() + "@" + n.currentTerm()).orElse("-")
                    + ":" + cluster.network.delivered());
        }
        return trace;
    }

    @Test
    void isolatedLeaderIsReplacedAndStepsDownOnHeal() {
        var cluster = new SimCluster(5, 7);
        assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 2_000));
        RaftNode old = cluster.leaders().getFirst();
        long oldTerm = old.currentTerm();

        cluster.network.isolate(old.id());
        assertTrue(cluster.sim.runUntil(
                () -> cluster.newestLeader().filter(n -> n != old).isPresent(), 2_000));
        RaftNode replacement = cluster.newestLeader().orElseThrow();
        assertTrue(replacement.currentTerm() > oldTerm);
        // Without leases the old leader still believes it leads; it cannot commit anything.
        assertEquals(Role.LEADER, old.role());

        cluster.network.heal();
        assertTrue(cluster.sim.runUntil(() -> old.role() == Role.FOLLOWER, 1_000));
        assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 2_000));
        assertEquals(1, cluster.leaders().size());
    }

    @Test
    void minorityNeverElectsALeader() {
        for (long seed = 1; seed <= 20; seed++) {
            var cluster = new SimCluster(5, seed);
            cluster.network.partition(Set.of("n1", "n2"), Set.of("n3", "n4", "n5"));
            cluster.sim.runFor(5_000);
            for (RaftNode leader : cluster.leaders()) {
                assertTrue(Set.of("n3", "n4", "n5").contains(leader.id()), "seed " + seed);
            }
            assertEquals(1, cluster.leaders().size(), "seed " + seed);
            // The minority keeps timing out, so its terms run ahead of the majority's.
            assertTrue(cluster.node("n1").currentTerm() > cluster.leaders().getFirst().currentTerm());
        }
    }

    @Test
    void noLeaderWithoutQuorumThenRecovery() {
        var cluster = new SimCluster(3, 11);
        assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 2_000));
        List<String> followers = cluster.ids.stream()
                .filter(id -> cluster.node(id).role() != Role.LEADER).toList();
        followers.forEach(cluster::crash);
        cluster.sim.runFor(3_000);
        followers.forEach(cluster::restart);
        assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 3_000));
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
    void electionSafetyUnderChaos(long seed) {
        var cluster = new SimCluster(5, seed);
        var random = cluster.sim.random();
        cluster.network.setDropRate(0.2);
        cluster.network.setDelay(1, 60);
        for (int round = 0; round < 40; round++) {
            switch (random.nextInt(4)) {
                case 0 -> cluster.network.heal();
                case 1 -> {
                    var shuffled = new ArrayList<>(cluster.ids);
                    Collections.shuffle(shuffled, random);
                    int cut = 1 + random.nextInt(shuffled.size() - 1);
                    cluster.network.partition(Set.copyOf(shuffled.subList(0, cut)),
                            Set.copyOf(shuffled.subList(cut, shuffled.size())));
                }
                case 2 -> {
                    String id = cluster.ids.get(random.nextInt(cluster.ids.size()));
                    if (cluster.node(id).isRunning()) {
                        cluster.crash(id);
                    } else {
                        cluster.restart(id);
                    }
                }
                default -> cluster.network.isolate(cluster.ids.get(random.nextInt(cluster.ids.size())));
            }
            cluster.sim.runFor(100 + random.nextInt(900));
        }
        // Safety was checked after every event; now check the cluster can still make progress.
        cluster.network.heal();
        cluster.network.setDropRate(0);
        for (String id : cluster.ids) {
            if (!cluster.node(id).isRunning()) {
                cluster.restart(id);
            }
        }
        assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 5_000), "no leader after heal");
        assertTrue(cluster.termsWithLeader() > 1, "chaos never forced a new election");
    }
}
