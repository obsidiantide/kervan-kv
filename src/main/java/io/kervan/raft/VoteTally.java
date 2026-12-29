package io.kervan.raft;

import java.util.HashSet;
import java.util.Set;

/** Votes a candidate has collected in one term. Counts each voter once. */
final class VoteTally {

    private final int clusterSize;
    private final Set<String> voters = new HashSet<>();

    VoteTally(int clusterSize, String self) {
        this.clusterSize = clusterSize;
        voters.add(self);
    }

    void record(String voter) {
        voters.add(voter);
    }

    boolean hasMajority() {
        return voters.size() > clusterSize / 2;
    }
}
