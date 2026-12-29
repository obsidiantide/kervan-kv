package io.kervan.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.kervan.kv.Command;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Replication across whole simulated clusters. SimCluster checks the safety properties after every event. */
class ReplicationTest {

    private static Command put(int i) {
        return new Command.Put("k" + i, "v" + i);
    }

    private static SimCluster electedCluster(int size, long seed) {
        var cluster = new SimCluster(size, seed);
        assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 2_000), "seed " + seed);
        return cluster;
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3, 5})
    void everyNodeCommitsEveryProposal(int size) {
        var cluster = electedCluster(size, 3);
        for (int i = 1; i <= 20; i++) {
            assertEquals(i, cluster.propose(put(i)).orElseThrow());
        }
        assertTrue(cluster.sim.runUntil(() -> cluster.allCommitted(20), 1_000));
        for (String id : cluster.ids) {
            assertEquals(20, cluster.log(id).lastIndex(), id);
            assertEquals(20, cluster.stateMachine(id).size(), id);
        }
        cluster.checkStateMachines();
    }

    @Test
    void restartedFollowerCatchesUpAcrossSeveralBatches() {
        var cluster = electedCluster(3, 5);
        String follower = cluster.ids.stream()
                .filter(id -> cluster.node(id).role() != Role.LEADER).findFirst().orElseThrow();
        cluster.crash(follower);
        int count = Replicator.MAX_BATCH * 3 + 7;
        for (int i = 1; i <= count; i++) {
            cluster.propose(put(i));
        }
        assertTrue(cluster.sim.runUntil(() -> cluster.maxCommitIndex() == count, 1_000),
                "two of three nodes are enough to commit");
        cluster.restart(follower);
        assertTrue(cluster.sim.runUntil(() -> cluster.allCommitted(count), 1_000));
        assertEquals(count, cluster.log(follower).lastIndex());
        cluster.checkStateMachines();
    }

    @Test
    void restartedNodeRebuildsItsStateFromTheLog() {
        var cluster = electedCluster(3, 21);
        for (int i = 1; i <= 30; i++) {
            cluster.propose(i % 3 == 0 ? new Command.Delete("k" + (i - 1)) : put(i));
        }
        assertTrue(cluster.sim.runUntil(() -> cluster.allCommitted(30), 1_000));
        var before = cluster.stateMachine("n2").contents();
        cluster.crash("n2");
        cluster.restart("n2");
        assertEquals(0, cluster.stateMachine("n2").lastApplied());
        assertTrue(cluster.sim.runUntil(() -> cluster.stateMachine("n2").lastApplied() == 30, 1_000));
        assertEquals(before, cluster.stateMachine("n2").contents());
        assertEquals(10, before.size(), "20 keys written, 10 of them deleted");
    }

    @Test
    void uncommittedEntriesOfAnIsolatedLeaderAreReplaced() {
        var cluster = electedCluster(5, 9);
        RaftNode old = cluster.newestLeader().orElseThrow();
        cluster.propose(put(1));
        assertTrue(cluster.sim.runUntil(() -> cluster.allCommitted(1), 1_000));

        cluster.network.isolate(old.id());
        for (int i = 2; i <= 4; i++) {
            old.propose(put(100 + i));
        }
        assertTrue(cluster.sim.runUntil(
                () -> cluster.newestLeader().filter(n -> n != old).isPresent(), 2_000));
        for (int i = 2; i <= 3; i++) {
            cluster.propose(put(i));
        }
        cluster.sim.runFor(500);
        assertEquals(1, old.commitIndex(), "an isolated leader cannot commit");
        assertEquals(4, cluster.log(old.id()).lastIndex());

        cluster.network.heal();
        assertTrue(cluster.sim.runUntil(() -> cluster.allCommitted(3), 2_000));
        assertEquals(3, cluster.log(old.id()).lastIndex(), "the stale suffix was truncated");
        assertEquals(put(3), cluster.log(old.id()).get(3).command());
        assertEquals(Map.of("k1", "v1", "k2", "v2", "k3", "v3"),
                cluster.stateMachine(old.id()).contents());
    }

    @Test
    void minorityPartitionCommitsNothing() {
        var cluster = electedCluster(5, 13);
        RaftNode leader = cluster.newestLeader().orElseThrow();
        var others = new ArrayList<>(cluster.ids);
        others.remove(leader.id());
        cluster.network.partition(Set.of(leader.id(), others.get(0)),
                Set.of(others.get(1), others.get(2), others.get(3)));
        leader.propose(put(1));
        cluster.sim.runFor(2_000);
        assertEquals(0, leader.commitIndex());
        assertEquals(1, cluster.log(others.get(0)).lastIndex(), "the entry is replicated, just not committed");
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
    void committedEntriesSurviveChaos(long seed) {
        var cluster = new SimCluster(5, seed);
        var random = cluster.sim.random();
        cluster.network.setDropRate(0.2);
        cluster.network.setDelay(1, 60);
        int proposed = 0;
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
            long until = cluster.sim.now() + 100 + random.nextInt(900);
            while (cluster.sim.now() < until) {
                // Leaders on both sides of a partition get proposals; only one side can commit them.
                for (RaftNode leader : cluster.leaders()) {
                    leader.propose(put(++proposed));
                }
                cluster.sim.runFor(20);
            }
        }
        cluster.network.heal();
        cluster.network.setDropRate(0);
        for (String id : cluster.ids) {
            if (!cluster.node(id).isRunning()) {
                cluster.restart(id);
            }
        }
        // One more entry in the final leader's term commits everything before it.
        assertTrue(cluster.sim.runUntil(cluster::hasStableLeader, 5_000), "no leader after heal");
        long last = cluster.propose(put(++proposed)).orElseThrow();
        assertTrue(cluster.sim.runUntil(() -> cluster.allCommitted(last), 5_000), "cluster did not converge");
        assertTrue(cluster.committedEntries().size() >= last);
        cluster.checkStateMachines();
        assertTrue(last > 50, "too few entries reached the log to mean anything: " + last);
    }
}
