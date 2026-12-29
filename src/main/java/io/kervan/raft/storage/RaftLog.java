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

    /**
     * Adds entries received from a leader. An entry already present with the same
     * term is kept; at the first one whose term differs, that entry and all that
     * follow it are removed and the rest of {@code entries} is appended (5.3).
     * Nothing past the last entry of {@code entries} is removed, so a delayed,
     * shorter request cannot undo a longer one that arrived first.
     *
     * @throws IllegalStateException if an entry at or below {@code commitIndex}
     *     would be removed; committed entries never change, so that is a bug
     */
    default void merge(List<LogEntry> entries, long commitIndex) {
        for (int i = 0; i < entries.size(); i++) {
            LogEntry entry = entries.get(i);
            if (entry.index() > lastIndex()) {
                append(entries.subList(i, entries.size()));
                return;
            }
            if (termAt(entry.index()) != entry.term()) {
                if (entry.index() <= commitIndex) {
                    throw new IllegalStateException("conflict at committed index " + entry.index()
                            + ": term " + termAt(entry.index()) + " vs " + entry.term());
                }
                truncateFrom(entry.index());
                append(entries.subList(i, entries.size()));
                return;
            }
        }
    }

    default long lastTerm() {
        return termAt(lastIndex());
    }

    @Override
    default void close() {
    }
}
