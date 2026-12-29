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
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The follower side of AppendEntries (5.3), driven by hand-written requests. */
class AppendRulesTest {

    private final Simulation sim = new Simulation(1);
    private final MemoryPersistentState state = new MemoryPersistentState();
    private final MemoryLog log = new MemoryLog();
    private final KvStateMachine stateMachine = new KvStateMachine();
    private final List<Message> sent = new ArrayList<>();
    private RaftNode node;

    @BeforeEach
    void setUp() {
        state.save(3, null);
        node = new RaftNode("n1", List.of("n1", "n2", "n3"), state, log, stateMachine,
                (to, message) -> sent.add(message), sim, new Random(1), RaftConfig.DEFAULT);
        node.start();
    }

    private static LogEntry entry(long term, long index) {
        return new LogEntry(term, index, new Command.Put("k" + index, "t" + term));
    }

    private static List<LogEntry> entries(long term, long from, long to) {
        var list = new ArrayList<LogEntry>();
        for (long i = from; i <= to; i++) {
            list.add(entry(term, i));
        }
        return list;
    }

    private Message.AppendEntriesReply append(long prevIndex, long prevTerm, List<LogEntry> entries, long commit) {
        node.receive(new Message.AppendEntries(3, "n2", prevIndex, prevTerm, entries, commit));
        return (Message.AppendEntriesReply) sent.getLast();
    }

    @Test
    void appendsToEmptyLogAndReportsMatch() {
        assertEquals(Message.AppendEntriesReply.accepted(3, "n1", 2), append(0, 0, entries(3, 1, 2), 0));
        assertEquals(entries(3, 1, 2), log.slice(1, 10));
        assertEquals("n2", node.leaderId());
    }

    @Test
    void heartbeatReportsOnlyWhatItChecked() {
        log.append(entries(1, 1, 4));
        // The follower has more entries, but the leader has only vouched for the first two.
        assertEquals(Message.AppendEntriesReply.accepted(3, "n1", 2), append(2, 1, List.of(), 0));
        assertEquals(4, log.lastIndex());
    }

    @Test
    void rejectsWhenLogIsTooShort() {
        log.append(entries(1, 1, 2));
        assertEquals(Message.AppendEntriesReply.rejected(3, "n1", 3), append(5, 3, entries(3, 6, 6), 0));
        assertEquals(2, log.lastIndex());
    }

    @Test
    void rejectsOnTermMismatchAndPointsAtStartOfThatTerm() {
        log.append(entries(1, 1, 2));
        log.append(entries(2, 3, 6));
        assertEquals(Message.AppendEntriesReply.rejected(3, "n1", 3), append(5, 3, List.of(), 0));
        assertEquals(6, log.lastIndex(), "a rejected request must not change the log");
    }

    @Test
    void conflictSearchStopsAboveCommitIndex() {
        log.append(entries(2, 1, 6));
        append(4, 2, List.of(), 4);
        assertEquals(4, node.commitIndex());
        assertEquals(Message.AppendEntriesReply.rejected(3, "n1", 5), append(6, 3, List.of(), 4));
    }

    @Test
    void replacesConflictingSuffix() {
        log.append(entries(1, 1, 2));
        log.append(entries(2, 3, 5));
        assertEquals(Message.AppendEntriesReply.accepted(3, "n1", 4), append(2, 1, entries(3, 3, 4), 0));
        assertEquals(4, log.lastIndex());
        assertEquals(3, log.termAt(3));
    }

    @Test
    void delayedShorterRequestDoesNotUndoLongerOne() {
        append(0, 0, entries(3, 1, 4), 0);
        assertEquals(Message.AppendEntriesReply.accepted(3, "n1", 2), append(0, 0, entries(3, 1, 2), 0));
        assertEquals(entries(3, 1, 4), log.slice(1, 10));
    }

    @Test
    void commitIndexIsCappedByLastNewEntryAndNeverGoesBack() {
        append(0, 0, entries(3, 1, 3), 10);
        assertEquals(3, node.commitIndex());
        // The leader may know more is committed, but this request vouched for index 1 only.
        append(1, 3, List.of(), 10);
        assertEquals(3, node.commitIndex());
        append(3, 3, List.of(), 2);
        assertEquals(3, node.commitIndex());
    }

    @Test
    void staleLeaderChangesNothing() {
        log.append(entries(1, 1, 2));
        node.receive(new Message.AppendEntries(2, "n3", 0, 0, entries(2, 1, 1), 1));
        assertEquals(Message.AppendEntriesReply.rejected(3, "n1", 0), sent.getLast());
        assertEquals(1, log.termAt(1));
        assertEquals(0, node.commitIndex());
        assertNull(node.leaderId());
    }

    @Test
    void validRequestPostponesElection() {
        for (int i = 0; i < 10; i++) {
            sim.runFor(RaftConfig.DEFAULT.electionTimeoutMin() - 1);
            append(0, 0, List.of(), 0);
        }
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(3, node.currentTerm());
    }

    @Test
    void appliesCommittedEntriesOnly() {
        append(0, 0, entries(3, 1, 4), 2);
        assertEquals(2, stateMachine.lastApplied());
        assertEquals(Map.of("k1", "t3", "k2", "t3"), stateMachine.contents());
        append(4, 3, List.of(), 4);
        assertEquals(4, stateMachine.lastApplied());
    }
}
