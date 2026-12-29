package io.kervan.raft.storage;

/** Persistent state that lives as long as the object. Simulated crashes keep the object. */
public final class MemoryPersistentState implements PersistentState {

    private long currentTerm;
    private String votedFor;

    @Override
    public long currentTerm() {
        return currentTerm;
    }

    @Override
    public String votedFor() {
        return votedFor;
    }

    @Override
    public void save(long term, String votedFor) {
        PersistentState.checkTransition(currentTerm, this.votedFor, term, votedFor);
        this.currentTerm = term;
        this.votedFor = votedFor;
    }
}
