package io.kervan.raft.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.kervan.kv.Command;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Behaviour every {@link RaftLog} implementation must share. */
abstract class RaftLogContract {

    protected RaftLog log;

    protected abstract RaftLog newLog();

    @BeforeEach
    void setUp() {
        log = newLog();
    }

    @AfterEach
    void tearDown() {
        log.close();
    }

    static LogEntry entry(long term, long index) {
        return new LogEntry(term, index, new Command.Put("k" + index, "v" + index));
    }

    static List<LogEntry> entries(long term, long from, long to) {
        var list = new ArrayList<LogEntry>();
        for (long i = from; i <= to; i++) {
            list.add(entry(term, i));
        }
        return list;
    }

    @Test
    void emptyLogHasSentinelAtZero() {
        assertEquals(0, log.lastIndex());
        assertEquals(0, log.lastTerm());
        assertEquals(0, log.termAt(0));
        assertEquals(List.of(), log.slice(1, 10));
    }

    @Test
    void appendsAndReads() {
        log.append(entries(1, 1, 3));
        log.append(entries(2, 4, 5));
        assertEquals(5, log.lastIndex());
        assertEquals(2, log.lastTerm());
        assertEquals(1, log.termAt(3));
        assertEquals(entry(2, 4), log.get(4));
        assertEquals(entries(1, 2, 3), log.slice(2, 2));
        assertEquals(entries(2, 4, 5), log.slice(4, 100));
        assertEquals(List.of(), log.slice(6, 100));
    }

    @Test
    void rejectsGapsAndOverlaps() {
        log.append(entries(1, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(1, 4))));
        assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(1, 2))));
        assertEquals(2, log.lastIndex());
    }

    @Test
    void rejectsDecreasingTerms() {
        log.append(entries(3, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(2, 2))));
        assertThrows(IllegalArgumentException.class,
                () -> log.append(List.of(entry(3, 2), entry(1, 3))));
        assertEquals(1, log.lastIndex());
    }

    @Test
    void outOfRangeReadsThrow() {
        log.append(entries(1, 1, 2));
        assertThrows(IndexOutOfBoundsException.class, () -> log.get(0));
        assertThrows(IndexOutOfBoundsException.class, () -> log.get(3));
        assertThrows(IndexOutOfBoundsException.class, () -> log.termAt(3));
        assertThrows(IndexOutOfBoundsException.class, () -> log.slice(0, 1));
    }

    @Test
    void truncatesSuffixAndAcceptsReplacement() {
        log.append(entries(1, 1, 5));
        log.truncateFrom(3);
        assertEquals(2, log.lastIndex());
        log.append(entries(2, 3, 4));
        assertEquals(entries(1, 1, 2), log.slice(1, 2));
        assertEquals(entries(2, 3, 4), log.slice(3, 10));
    }

    @Test
    void truncateAtEndIsNoOpAndBeyondThrows() {
        log.append(entries(1, 1, 2));
        log.truncateFrom(3);
        assertEquals(2, log.lastIndex());
        assertThrows(IndexOutOfBoundsException.class, () -> log.truncateFrom(4));
        assertThrows(IndexOutOfBoundsException.class, () -> log.truncateFrom(0));
    }

    @Test
    void truncateEverything() {
        log.append(entries(1, 1, 3));
        log.truncateFrom(1);
        assertEquals(0, log.lastIndex());
        log.append(entries(4, 1, 1));
        assertEquals(4, log.lastTerm());
    }

    @Test
    void mergeKeepsMatchingEntriesAndAppendsTheRest() {
        log.append(entries(1, 1, 3));
        log.merge(entries(1, 2, 5), 0);
        assertEquals(entries(1, 1, 5), log.slice(1, 10));
    }

    @Test
    void mergeReplacesFromFirstConflict() {
        log.append(entries(1, 1, 5));
        log.merge(entries(2, 3, 4), 2);
        assertEquals(4, log.lastIndex());
        assertEquals(entries(1, 1, 2), log.slice(1, 2));
        assertEquals(entries(2, 3, 4), log.slice(3, 10));
    }

    @Test
    void mergeOfAShorterPrefixRemovesNothing() {
        log.append(entries(1, 1, 5));
        log.merge(entries(1, 1, 2), 0);
        log.merge(List.of(), 0);
        assertEquals(5, log.lastIndex());
    }

    @Test
    void mergeRefusesToReplaceCommittedEntries() {
        log.append(entries(1, 1, 3));
        assertThrows(IllegalStateException.class, () -> log.merge(entries(2, 3, 3), 3));
        assertEquals(entries(1, 1, 3), log.slice(1, 10));
    }

    @Test
    void mergeWithAGapThrows() {
        log.append(entries(1, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> log.merge(entries(1, 4, 5), 0));
        assertEquals(2, log.lastIndex());
    }
}
