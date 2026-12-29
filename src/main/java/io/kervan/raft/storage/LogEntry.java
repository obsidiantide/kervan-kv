package io.kervan.raft.storage;

import io.kervan.kv.Command;
import java.util.Objects;

/** One slot of the Raft log: a command and the term in which a leader received it. */
public record LogEntry(long term, long index, Command command) {

    public LogEntry {
        if (term < 1) {
            throw new IllegalArgumentException("term must be positive: " + term);
        }
        if (index < 1) {
            throw new IllegalArgumentException("index must be positive: " + index);
        }
        Objects.requireNonNull(command, "command");
    }
}
