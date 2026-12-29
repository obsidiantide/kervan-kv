package io.kervan.raft.storage;

import java.io.Closeable;
import java.util.List;

/**
 * The replicated log. Indexes start at 1; index 0 is a virtual entry with term 0,
 * which makes the AppendEntries consistency check uniform for the first entry.
 */
public interface RaftLog extends Closeable {

    long lastIndex();

    /** Term of the entry at {@code index}, or 0 for index 0. */
    long termAt(long index);

    LogEntry get(long index);

    /** Up to {@code max} entries starting at {@code from}; empty if {@code from > lastIndex()}. */
    List<LogEntry> slice(long from, int max);

    /** Appends entries that must continue the log without gaps. Durable on return. */
    void append(List<LogEntry> entries);

    /** Removes the entry at {@code index} and everything after it. Durable on return. */
    void truncateFrom(long index);

    default long lastTerm() {
        return termAt(lastIndex());
    }

    @Override
    default void close() {
    }
}
