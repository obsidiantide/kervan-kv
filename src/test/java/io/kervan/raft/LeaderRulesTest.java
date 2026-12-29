package io.kervan.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.kervan.kv.Command;
import io.kervan.kv.KvStateMachine;
import io.kervan.raft.storage.LogEntry;
import io.kervan.raft.storage.MemoryLog;
import io.kervan.raft.storage.MemoryPersistentState;
import io.kervan.sim.Simulation;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** The leader side of replication, driven by hand-written replies from two followers. */
class LeaderRulesTest {

    private record Sent(String to, Message message) {
    }

    private final Simulation sim = new Simulation(1);
    private final MemoryPersistentState state = new MemoryPersistentState();
    private final MemoryLog log = new MemoryLog();
    private final List<Sent> sent = new ArrayList<>();
    private final RaftNode node = new RaftNode("n1", List.of("n1", "n2", "n3"), state, log, new KvStateMachine(),
            (to, message) -> sent.add(new Sent(to, message)), sim, new Random(1), RaftConfig.DEFAULT);

    private static Command put(String key) {
        return new Command.Put(key, "v");
    }

    /** Makes n1 leader of term {@code term} with n2's vote. */
    private void elect(long term) {
        state.save(term - 1, null);
        node.start();
        sim.runFor(RaftConfig.DEFAULT.electionTimeoutMax());
        node.receive(new Message.VoteReply(term, "n2", true));
        assertEquals(Role.LEADER, node.role());
        sent.clear();
    }

    private Message.AppendEntries lastTo(String peer) {
        return sent.reversed().stream().filter(s -> s.to().equals(peer))
                .map(s -> (Message.AppendEntries) s.message()).findFirst().orElseThrow();
    }

    @Test
    void followerRefusesProposals() {
        node.start();
        assertEquals(OptionalLong.empty(), node.propose(put("a")));
        assertEquals(0, log.lastIndex());
    }

    @Test
    void proposalIsAppendedAndSentToEveryPeer() {
        elect(1);
        assertEquals(OptionalLong.of(1), node.propose(put("a")));
        var expected = new Message.AppendEntries(1, "n1", 0, 0, List.of(new LogEntry(1, 1, put("a"))), 0);
        assertEquals(List.of(new Sent("n2", expected), new Sent("n3", expected)), sent);
        assertEquals(0, node.commitIndex());
    }

    @Test
    void commitsOnceAMajorityHasTheEntry() {
        elect(1);
        node.propose(put("a"));
        node.propose(put("b"));
        node.receive(Message.AppendEntriesReply.accepted(1, "n2", 1));
        assertEquals(1, node.commitIndex());
        node.receive(Message.AppendEntriesReply.accepted(1, "n3", 2));
        assertEquals(2, node.commitIndex());
        // The next heartbeat tells followers.
        sim.runFor(RaftConfig.DEFAULT.heartbeatInterval());
        assertEquals(2, lastTo("n2").leaderCommit());
    }

    @Test
    void entryFromEarlierTermIsNotCommittedByCountingReplicas() {
        log.append(List.of(new LogEntry(1, 1, put("old"))));
        elect(3);
        node.receive(Message.AppendEntriesReply.accepted(3, "n2", 1));
        assertEquals(0, node.commitIndex(), "an old-term entry on a majority is not yet safe (Figure 8)");
        node.propose(put("new"));
        node.receive(Message.AppendEntriesReply.accepted(3, "n2", 2));
        assertEquals(2, node.commitIndex(), "committing index 2 commits index 1 with it");
    }

    @Test
    void rejectionMovesNextIndexToTheHintAndRetriesAtOnce() {
        log.append(List.of(new LogEntry(1, 1, put("a")), new LogEntry(1, 2, put("b")),
                new LogEntry(2, 3, put("c"))));
        elect(3);
        assertEquals(4, node.replicator().nextIndex("n2"));
        node.receive(Message.AppendEntriesReply.rejected(3, "n2", 2));
        Message.AppendEntries retry = lastTo("n2");
        assertEquals(1, retry.prevLogIndex());
        assertEquals(1, retry.prevLogTerm());
        assertEquals(log.slice(2, 10), retry.entries());
    }

    @Test
    void staleAndDuplicateRepliesAreHarmless() {
        elect(1);
        for (int i = 0; i < 5; i++) {
            node.propose(put("k" + i));
        }
        node.receive(Message.AppendEntriesReply.accepted(1, "n2", 5));
        node.receive(Message.AppendEntriesReply.accepted(1, "n2", 3));
        node.receive(Message.AppendEntriesReply.rejected(1, "n2", 4));
        assertEquals(5, node.replicator().matchIndex("n2"));
        assertEquals(6, node.replicator().nextIndex("n2"));
        node.receive(Message.AppendEntriesReply.accepted(0, "n3", 5));
        assertEquals(0, node.replicator().matchIndex("n3"), "a reply from an older term must not count");
    }

    @Test
    void farBehindFollowerIsSentBatches() {
        elect(1);
        for (int i = 0; i < 150; i++) {
            node.propose(put("k" + i));
        }
        sent.clear();
        sim.runFor(RaftConfig.DEFAULT.heartbeatInterval());
        assertEquals(Replicator.MAX_BATCH, lastTo("n3").entries().size());
        node.receive(Message.AppendEntriesReply.accepted(1, "n3", 64));
        assertEquals(65, lastTo("n3").entries().getFirst().index());
        node.receive(Message.AppendEntriesReply.accepted(1, "n3", 128));
        assertEquals(log.slice(129, 100), lastTo("n3").entries());
        int before = sent.size();
        node.receive(Message.AppendEntriesReply.accepted(1, "n3", 150));
        assertEquals(before, sent.size(), "a follower that caught up waits for the next heartbeat");
    }

    @Test
    void singleNodeCommitsImmediately() {
        var solo = new RaftNode("n1", List.of("n1"), state, log, new KvStateMachine(), (to, message) -> { }, sim,
                new Random(1), RaftConfig.DEFAULT);
        solo.start();
        sim.runFor(RaftConfig.DEFAULT.electionTimeoutMax());
        assertEquals(OptionalLong.of(1), solo.propose(put("a")));
        assertEquals(1, solo.commitIndex());
    }
}
