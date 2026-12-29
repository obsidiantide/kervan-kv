package io.kervan.raft.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileLogTest extends RaftLogContract {

    @TempDir
    Path dir;

    private Path file() {
        return dir.resolve("raft.log");
    }

    @Override
    protected RaftLog newLog() {
        return FileLog.open(file());
    }

    private RaftLog reopen() {
        log.close();
        log = FileLog.open(file());
        return log;
    }

    @Test
    void survivesReopen() {
        log.append(entries(1, 1, 3));
        log.append(entries(2, 4, 6));
        reopen();
        assertEquals(6, log.lastIndex());
        assertEquals(entries(1, 1, 3), log.slice(1, 3));
        assertEquals(entries(2, 4, 6), log.slice(4, 3));
    }

    @Test
    void truncationIsDurable() {
        log.append(entries(1, 1, 5));
        log.truncateFrom(2);
        log.append(entries(3, 2, 2));
        reopen();
        assertEquals(2, log.lastIndex());
        assertEquals(entry(1, 1), log.get(1));
        assertEquals(entry(3, 2), log.get(2));
    }

    @Test
    void dropsTornTailOnEveryCutPoint() throws IOException {
        log.append(entries(1, 1, 2));
        long intact = Files.size(file());
        log.append(entries(1, 3, 3));
        long full = Files.size(file());
        log.close();
        byte[] bytes = Files.readAllBytes(file());
        for (long cut = intact; cut < full; cut++) {
            Files.write(file(), Arrays.copyOf(bytes, (int) cut));
            log = FileLog.open(file());
            assertEquals(2, log.lastIndex(), "cut at " + cut);
            assertEquals(intact, Files.size(file()), "file not truncated at cut " + cut);
            log.close();
        }
        log = FileLog.open(file());
    }

    @Test
    void stopsAtCorruptedRecordAndKeepsPrefix() throws IOException {
        log.append(entries(1, 1, 4));
        log.close();
        long size = Files.size(file());
        long recordSize = size / 4;
        try (var raf = new RandomAccessFile(file().toFile(), "rw")) {
            long position = recordSize * 2 + recordSize - 1;
            raf.seek(position);
            int b = raf.read();
            raf.seek(position);
            raf.write(b ^ 0xFF);
        }
        log = FileLog.open(file());
        assertEquals(2, log.lastIndex());
        log.append(entries(2, 3, 3));
        reopen();
        assertEquals(3, log.lastIndex());
        assertEquals(2, log.lastTerm());
    }

    @Test
    void randomizedOperationsMatchMemoryLog() {
        var random = new Random(7);
        var reference = new MemoryLog();
        long term = 1;
        for (int step = 0; step < 300; step++) {
            if (random.nextInt(4) == 0 && reference.lastIndex() > 0) {
                long from = 1 + random.nextLong(reference.lastIndex());
                reference.truncateFrom(from);
                log.truncateFrom(from);
                term += random.nextInt(2);
            } else {
                long next = reference.lastIndex() + 1;
                var batch = entries(term, next, next + random.nextInt(4));
                reference.append(batch);
                log.append(batch);
            }
            if (step % 50 == 0) {
                reopen();
            }
        }
        reopen();
        assertEquals(reference.lastIndex(), log.lastIndex());
        assertEquals(reference.slice(1, Integer.MAX_VALUE), log.slice(1, Integer.MAX_VALUE));
    }
}
