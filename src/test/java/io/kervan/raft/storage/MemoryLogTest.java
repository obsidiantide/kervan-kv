package io.kervan.raft.storage;

class MemoryLogTest extends RaftLogContract {

    @Override
    protected RaftLog newLog() {
        return new MemoryLog();
    }
}
