package io.kervan.raft;

import io.kervan.raft.storage.LogEntry;
import java.util.List;

/** RPCs exchanged between nodes. Every message carries the sender's term (5.1). */
public sealed interface Message {

    long term();

    String from();

    /** Sent by a candidate to ask for a vote (5.2). */
    record RequestVote(long term, String from, long lastLogIndex, long lastLogTerm) implements Message {
    }

    record VoteReply(long term, String from, boolean granted) implements Message {
    }

    /**
     * Sent by a leader to replicate {@code entries}, which follow the entry at
     * {@code prevLogIndex}. With no entries it is a heartbeat that still runs the
     * consistency check and carries the leader's commit index (5.3).
     */
    record AppendEntries(long term, String from, long prevLogIndex, long prevLogTerm,
            List<LogEntry> entries, long leaderCommit) implements Message {

        public AppendEntries {
            entries = List.copyOf(entries);
            if (!entries.isEmpty() && entries.getFirst().index() != prevLogIndex + 1) {
                throw new IllegalArgumentException("entries start at " + entries.getFirst().index()
                        + ", expected " + (prevLogIndex + 1));
            }
        }
    }

    /**
     * On success, {@code matchIndex} is the last index the follower now knows to
     * match the leader's log. On failure, {@code conflictIndex} is the index the
     * leader should retry from, which lets it skip a whole conflicting term in one
     * round trip instead of one entry at a time (end of 5.3).
     */
    record AppendEntriesReply(long term, String from, boolean success, long matchIndex, long conflictIndex)
            implements Message {

        static AppendEntriesReply accepted(long term, String from, long matchIndex) {
            return new AppendEntriesReply(term, from, true, matchIndex, 0);
        }

        static AppendEntriesReply rejected(long term, String from, long conflictIndex) {
            return new AppendEntriesReply(term, from, false, 0, conflictIndex);
        }
    }
}
