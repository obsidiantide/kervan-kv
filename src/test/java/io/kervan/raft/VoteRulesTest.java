package io.kervan.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.kervan.kv.Command;
import io.kervan.kv.KvStateMachine;
import io.kervan.raft.storage.LogEntry;
import io.kervan.raft.storage.MemoryLog;
import io.kervan.raft.storage.MemoryPersistentState;
import io.kervan.sim.Simulation;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Drives a single node with hand-written messages and checks its replies. */
class VoteRulesTest {

    private record Sent(String to, Message message) {
    }

    private final Simulation sim = new Simulation(1);
    private final MemoryPersistentState state = new MemoryPersistentState();
    private final MemoryLog log = new MemoryLog();
    private final List<Sent> sent = new ArrayList<>();
    private RaftNode node;

    @BeforeEach
    void setUp() {
        node = newNode();
        node.start();
    }

    private RaftNode newNode() {
        return new RaftNode("n1", List.of("n1", "n2", "n3"), state, log, new KvStateMachine(),
                (to, message) -> sent.add(new Sent(to, message)), sim, new Random(1), RaftConfig.DEFAULT);
    }

    private Message.VoteReply lastReply() {
        return (Message.VoteReply) sent.getLast().message();
    }

    @Test
    void grantsFirstVoteInATermAndRefusesTheSecond() {
        node.receive(new Message.RequestVote(2, "n2", 0, 0));
        assertEquals(new Message.VoteReply(2, "n1", true), lastReply());
        node.receive(new Message.RequestVote(2, "n3", 0, 0));
        assertEquals(new Message.VoteReply(2, "n1", false), lastReply());
        // A retried request from the same candidate is granted again.
        node.receive(new Message.RequestVote(2, "n2", 0, 0));
        assertEquals(new Message.VoteReply(2, "n1", true), lastReply());
    }

    @Test
    void voteSurvivesRestart() {
        node.receive(new Message.RequestVote(5, "n2", 0, 0));
        node.stop();
        node = newNode();
        node.start();
        node.receive(new Message.RequestVote(5, "n3", 0, 0));
        assertEquals(new Message.VoteReply(5, "n1", false), lastReply());
        assertEquals("n2", state.votedFor());
    }

    @Test
    void refusesCandidateFromOlderTerm() {
        state.save(4, null);
        node.receive(new Message.RequestVote(3, "n2", 0, 0));
        assertEquals(new Message.VoteReply(4, "n1", false), lastReply());
        assertEquals(4, node.currentTerm());
        assertNull(state.votedFor());
    }

    @Test
    void refusesCandidateWithOlderLastTerm() {
        log.append(List.of(entry(1, 1), entry(3, 2)));
        node.receive(new Message.RequestVote(4, "n2", 10, 2));
        assertEquals(new Message.VoteReply(4, "n1", false), lastReply());
        // The higher term is adopted even though the vote is refused.
        assertEquals(4, node.currentTerm());
        assertEquals(Role.FOLLOWER, node.role());
    }

    @Test
    void refusesCandidateWithShorterLogInSameLastTerm() {
        log.append(List.of(entry(2, 1), entry(2, 2)));
        node.receive(new Message.RequestVote(3, "n2", 1, 2));
        assertEquals(new Message.VoteReply(3, "n1", false), lastReply());
        node.receive(new Message.RequestVote(3, "n3", 2, 2));
        assertEquals(new Message.VoteReply(3, "n1", true), lastReply());
    }

    @Test
    void grantsCandidateWithNewerLastTermEvenIfShorter() {
        log.append(List.of(entry(1, 1), entry(1, 2), entry(1, 3)));
        node.receive(new Message.RequestVote(3, "n2", 1, 2));
        assertEquals(new Message.VoteReply(3, "n1", true), lastReply());
    }

    @Test
    void timeoutStartsElectionWithVoteForSelf() {
        log.append(List.of(entry(1, 1)));
        sim.runFor(RaftConfig.DEFAULT.electionTimeoutMax());
        assertEquals(Role.CANDIDATE, node.role());
        assertEquals(1, node.currentTerm());
        assertEquals("n1", state.votedFor());
        assertEquals(List.of(
                new Sent("n2", new Message.RequestVote(1, "n1", 1, 1)),
                new Sent("n3", new Message.RequestVote(1, "n1", 1, 1))), sent);
    }

    @Test
    void oneGrantedVoteMakesLeaderOfThree() {
        sim.runFor(RaftConfig.DEFAULT.electionTimeoutMax());
        node.receive(new Message.VoteReply(1, "n2", false));
        assertEquals(Role.CANDIDATE, node.role());
        node.receive(new Message.VoteReply(1, "n2", true));
        assertEquals(Role.LEADER, node.role());
        assertEquals(new Sent("n3", new Message.AppendEntries(1, "n1", 0, 0, List.of(), 0)), sent.getLast());
    }

    @Test
    void ignoresVotesFromAnEarlierElection() {
        sim.runFor(RaftConfig.DEFAULT.electionTimeoutMax());
        sim.runFor(RaftConfig.DEFAULT.electionTimeoutMax());
        assertEquals(2, node.currentTerm());
        node.receive(new Message.VoteReply(1, "n2", true));
        assertEquals(Role.CANDIDATE, node.role());
    }

    @Test
    void candidateYieldsToLeaderOfSameTerm() {
        sim.runFor(RaftConfig.DEFAULT.electionTimeoutMax());
        node.receive(new Message.AppendEntries(1, "n3", 0, 0, List.of(), 0));
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals("n3", node.leaderId());
        assertEquals(1, node.currentTerm());
    }

    @Test
    void staleLeaderIsAnsweredWithCurrentTerm() {
        state.save(6, null);
        node.receive(new Message.AppendEntries(5, "n2", 0, 0, List.of(), 0));
        assertEquals(new Sent("n2", Message.AppendEntriesReply.rejected(6, "n1", 0)), sent.getLast());
        assertNull(node.leaderId());
    }

    @Test
    void leaderStepsDownOnHigherTerm() {
        sim.runFor(RaftConfig.DEFAULT.electionTimeoutMax());
        node.receive(new Message.VoteReply(1, "n3", true));
        assertEquals(Role.LEADER, node.role());
        node.receive(Message.AppendEntriesReply.rejected(2, "n2", 0));
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(2, node.currentTerm());
        int before = sent.size();
        sim.runFor(RaftConfig.DEFAULT.heartbeatInterval() * 2);
        assertEquals(before, sent.size(), "former leader kept sending heartbeats");
    }

    @Test
    void stoppedNodeIgnoresEverything() {
        node.stop();
        node.receive(new Message.RequestVote(9, "n2", 0, 0));
        sim.runFor(10_000);
        assertEquals(List.of(), sent);
        assertEquals(0, node.currentTerm());
    }

    private static LogEntry entry(long term, long index) {
        return new LogEntry(term, index, new Command.Put("k", "v"));
    }
}
