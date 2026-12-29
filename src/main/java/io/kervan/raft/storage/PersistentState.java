package io.kervan.raft.storage;

import java.util.Objects;

/**
 * The two fields Raft requires to be on stable storage before a node answers any
 * RPC (Figure 2): the latest term the node has seen and whom it voted for in it.
 * Losing either lets a restarted node vote twice in one term, which can elect two
 * leaders.
 */
public interface PersistentState {

    long currentTerm();

    /** Candidate voted for in the current term, or null. */
    String votedFor();

    /** Stores both fields atomically. Durable on return. */
    void save(long term, String votedFor);

    /**
     * Rejects updates that would break election safety: the term may only grow,
     * and within one term a cast vote cannot move to another candidate.
     */
    static void checkTransition(long oldTerm, String oldVote, long newTerm, String newVote) {
        if (newTerm < oldTerm) {
            throw new IllegalArgumentException("term went back from " + oldTerm + " to " + newTerm);
        }
        if (newTerm == oldTerm && oldVote != null && !Objects.equals(oldVote, newVote)) {
            throw new IllegalArgumentException(
                    "already voted for " + oldVote + " in term " + oldTerm + ", not " + newVote);
        }
    }
}
