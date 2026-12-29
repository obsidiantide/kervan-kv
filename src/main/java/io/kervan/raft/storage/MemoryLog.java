package io.kervan.raft.storage;

import java.util.ArrayList;
import java.util.List;

/** A log kept only in memory. Used directly in simulations and as the read cache of {@link FileLog}. */
public final class MemoryLog implements RaftLog {

    private final List<LogEntry> entries = new ArrayList<>();

    @Override
    public long lastIndex() {
        return entries.size();
    }

    @Override
    public long termAt(long index) {
        return index == 0 ? 0 : get(index).term();
    }

    @Override
    public LogEntry get(long index) {
        if (index < 1 || index > lastIndex()) {
            throw new IndexOutOfBoundsException("index " + index + " outside 1.." + lastIndex());
        }
        return entries.get((int) (index - 1));
    }

    @Override
    public List<LogEntry> slice(long from, int max) {
        if (from < 1) {
            throw new IndexOutOfBoundsException("index " + from);
        }
        if (from > lastIndex() || max <= 0) {
            return List.of();
        }
        int start = (int) (from - 1);
        int end = (int) Math.min(entries.size(), (long) start + max);
        return List.copyOf(entries.subList(start, end));
    }

    @Override
    public void append(List<LogEntry> newEntries) {
        checkContiguous(lastIndex(), lastTerm(), newEntries);
        entries.addAll(newEntries);
    }

    @Override
    public void truncateFrom(long index) {
        if (index < 1 || index > lastIndex() + 1) {
            throw new IndexOutOfBoundsException("index " + index + " outside 1.." + (lastIndex() + 1));
        }
        entries.subList((int) (index - 1), entries.size()).clear();
    }

    static void checkContiguous(long lastIndex, long lastTerm, List<LogEntry> newEntries) {
        long expected = lastIndex + 1;
        long term = lastTerm;
        for (LogEntry entry : newEntries) {
            if (entry.index() != expected) {
                throw new IllegalArgumentException("expected index " + expected + ", got " + entry.index());
            }
            if (entry.term() < term) {
                throw new IllegalArgumentException(
                        "term " + entry.term() + " at index " + entry.index() + " is below " + term);
            }
            expected++;
            term = entry.term();
        }
    }
}
