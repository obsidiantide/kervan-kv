package io.kervan.raft.storage;

import io.kervan.kv.Command;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * An append-only log file with an in-memory copy for reads.
 *
 * <p>Record layout: {@code length:int crc:int term:long index:long command:bytes},
 * where {@code length} counts the bytes after the crc and {@code crc} covers them.
 * On open the file is scanned from the start; the first record that is short or
 * fails its checksum marks a write that was cut off by a crash, and the file is
 * truncated there. Such a record was never acknowledged, because append returns
 * only after {@code force}.
 */
public final class FileLog implements RaftLog {

    private static final int HEADER = Integer.BYTES * 2;
    private static final int FIXED_BODY = Long.BYTES * 2;

    private final FileChannel channel;
    private final MemoryLog cache = new MemoryLog();
    /** offsets.get(i) is the file position of the record for index i + 1. */
    private final List<Long> offsets = new ArrayList<>();
    private long end;

    private FileLog(FileChannel channel) {
        this.channel = channel;
    }

    public static FileLog open(Path file) {
        try {
            var channel = FileChannel.open(file,
                    StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
            var log = new FileLog(channel);
            log.recover();
            return log;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void recover() throws IOException {
        long size = channel.size();
        long position = 0;
        List<LogEntry> recovered = new ArrayList<>();
        var header = ByteBuffer.allocate(HEADER);
        while (true) {
            header.clear();
            if (position + HEADER > size || channel.read(header, position) < HEADER) {
                break;
            }
            header.flip();
            int length = header.getInt();
            int crc = header.getInt();
            if (length < FIXED_BODY || position + HEADER + length > size) {
                break;
            }
            var body = ByteBuffer.allocate(length);
            channel.read(body, position + HEADER);
            if (checksum(body.array()) != crc) {
                break;
            }
            body.flip();
            long term = body.getLong();
            long index = body.getLong();
            if (index != recovered.size() + 1) {
                break;
            }
            byte[] command = new byte[body.remaining()];
            body.get(command);
            recovered.add(new LogEntry(term, index, Command.decode(command)));
            offsets.add(position);
            position += HEADER + length;
        }
        cache.append(recovered);
        end = position;
        if (end < size) {
            channel.truncate(end);
            channel.force(true);
        }
    }

    @Override
    public long lastIndex() {
        return cache.lastIndex();
    }

    @Override
    public long termAt(long index) {
        return cache.termAt(index);
    }

    @Override
    public LogEntry get(long index) {
        return cache.get(index);
    }

    @Override
    public List<LogEntry> slice(long from, int max) {
        return cache.slice(from, max);
    }

    @Override
    public void append(List<LogEntry> entries) {
        if (entries.isEmpty()) {
            return;
        }
        MemoryLog.checkContiguous(lastIndex(), lastTerm(), entries);
        List<Long> newOffsets = new ArrayList<>(entries.size());
        var buffers = new ArrayList<ByteBuffer>(entries.size());
        long position = end;
        for (LogEntry entry : entries) {
            ByteBuffer record = encode(entry);
            newOffsets.add(position);
            position += record.remaining();
            buffers.add(record);
        }
        try {
            long at = end;
            for (ByteBuffer record : buffers) {
                while (record.hasRemaining()) {
                    at += channel.write(record, at);
                }
            }
            channel.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        cache.append(entries);
        offsets.addAll(newOffsets);
        end = position;
    }

    @Override
    public void truncateFrom(long index) {
        cache.truncateFrom(index);
        int keep = (int) (index - 1);
        if (keep == offsets.size()) {
            return;
        }
        long newEnd = offsets.get(keep);
        try {
            channel.truncate(newEnd);
            channel.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        offsets.subList(keep, offsets.size()).clear();
        end = newEnd;
    }

    @Override
    public void close() {
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static ByteBuffer encode(LogEntry entry) {
        byte[] command = entry.command().encode();
        int length = FIXED_BODY + command.length;
        var body = ByteBuffer.allocate(length);
        body.putLong(entry.term()).putLong(entry.index()).put(command);
        var record = ByteBuffer.allocate(HEADER + length);
        record.putInt(length).putInt(checksum(body.array())).put(body.array());
        return record.flip();
    }

    private static int checksum(byte[] bytes) {
        var crc = new CRC32();
        crc.update(bytes);
        return (int) crc.getValue();
    }
}
