package io.kervan.raft;

/** RPCs exchanged between nodes. Every message carries the sender's term (5.1). */
public sealed interface Message {

    long term();

    String from();

    /** Sent by a candidate to ask for a vote (5.2). */
    record RequestVote(long term, String from, long lastLogIndex, long lastLogTerm) implements Message {
    }

    record VoteReply(long term, String from, boolean granted) implements Message {
    }

    /** Sent by a leader to keep followers from starting elections; AppendEntries with no entries. */
    record Heartbeat(long term, String from) implements Message {
    }

    record HeartbeatReply(long term, String from) implements Message {
    }
}
