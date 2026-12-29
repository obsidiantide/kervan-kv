package io.kervan.raft;

import io.kervan.raft.storage.RaftLog;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The leader's per-follower bookkeeping for one term: {@code nextIndex}, the next
 * entry to send, and {@code matchIndex}, the highest entry known to be replicated
 * (Figure 2, 5.3). A new leader starts every {@code nextIndex} just past its own
 * log and walks it back as followers reject requests.
 */
final class Replicator {

    /** Entries per AppendEntries, so a far-behind follower is caught up in bounded messages. */
    static final int MAX_BATCH = 64;

    private final String self;
    private final long term;
    private final RaftLog log;
    private final Transport transport;
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();

    Replicator(String self, long term, List<String> peers, RaftLog log, Transport transport) {
        this.self = self;
        this.term = term;
        this.log = log;
        this.transport = transport;
        for (String peer : peers) {
            nextIndex.put(peer, log.lastIndex() + 1);
            matchIndex.put(peer, 0L);
        }
    }

    void sendAll(long commitIndex) {
        for (String peer : nextIndex.keySet()) {
            send(peer, commitIndex);
        }
    }

    /** Sends the follower everything from its {@code nextIndex}, up to {@link #MAX_BATCH} entries. */
    void send(String peer, long commitIndex) {
        long next = nextIndex.get(peer);
        long prev = next - 1;
        transport.send(peer, new Message.AppendEntries(term, self, prev, log.termAt(prev),
                log.slice(next, MAX_BATCH), commitIndex));
    }

    /**
     * Updates the follower's progress. Replies can be duplicated, reordered or stale,
     * so {@code matchIndex} only grows and {@code nextIndex} never drops to or below it.
     * Returns whether the follower should get another request right away: after a
     * rejection, or while it is still behind.
     */
    boolean onReply(Message.AppendEntriesReply reply) {
        String peer = reply.from();
        long match = matchIndex.get(peer);
        long next = nextIndex.get(peer);
        if (reply.success()) {
            if (reply.matchIndex() <= match) {
                return false;
            }
            matchIndex.put(peer, reply.matchIndex());
            nextIndex.put(peer, Math.max(next, reply.matchIndex() + 1));
            return nextIndex.get(peer) <= log.lastIndex();
        }
        if (reply.conflictIndex() >= next) {
            // Answers a request older than the current nextIndex; a newer one is on its way.
            return false;
        }
        nextIndex.put(peer, Math.max(match + 1, reply.conflictIndex()));
        return true;
    }

    /** The highest index stored on a majority of the cluster, counting the leader's own log. */
    long majorityMatchIndex() {
        long[] indexes = new long[matchIndex.size() + 1];
        int i = 0;
        for (long match : matchIndex.values()) {
            indexes[i++] = match;
        }
        indexes[i] = log.lastIndex();
        Arrays.sort(indexes);
        // With n members sorted ascending, the entry at (n - 1) / 2 is held by at least n / 2 + 1 of them.
        return indexes[(indexes.length - 1) / 2];
    }

    long nextIndex(String peer) {
        return nextIndex.get(peer);
    }

    long matchIndex(String peer) {
        return matchIndex.get(peer);
    }
}
