package io.kervan.raft.storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32;

/**
 * Term and vote in a small file, replaced as a whole on every save: the new
 * contents go to a temporary file, which is synced and then renamed over the old
 * one. A crash leaves either the old or the new state, never a mix.
 *
 * <p>Layout: {@code term:long voteLength:int vote:bytes crc:int}, with
 * {@code voteLength = -1} for no vote.
 */
public final class FilePersistentState implements PersistentState {

    private final Path file;
    private final Path temp;
    private long currentTerm;
    private String votedFor;

    private FilePersistentState(Path file) {
        this.file = file;
        this.temp = file.resolveSibling(file.getFileName() + ".tmp");
    }

    public static FilePersistentState open(Path file) {
        var state = new FilePersistentState(file);
        if (Files.exists(file)) {
            state.load();
        }
        return state;
    }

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
        byte[] vote = votedFor == null ? null : votedFor.getBytes(StandardCharsets.UTF_8);
        int voteLength = vote == null ? 0 : vote.length;
        var buffer = ByteBuffer.allocate(Long.BYTES + Integer.BYTES * 2 + voteLength);
        buffer.putLong(term).putInt(vote == null ? -1 : vote.length);
        if (vote != null) {
            buffer.put(vote);
        }
        buffer.putInt(checksum(buffer.array(), buffer.position()));
        buffer.flip();
        try {
            try (var channel = FileChannel.open(temp, StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            syncDirectory(file.toAbsolutePath().getParent());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        this.currentTerm = term;
        this.votedFor = votedFor;
    }

    private void load() {
        try {
            var buffer = ByteBuffer.wrap(Files.readAllBytes(file));
            if (buffer.remaining() < Long.BYTES + Integer.BYTES * 2) {
                throw new IllegalStateException("state file too short: " + file);
            }
            long term = buffer.getLong();
            int voteLength = buffer.getInt();
            if (voteLength < -1 || voteLength > buffer.remaining() - Integer.BYTES) {
                throw new IllegalStateException("bad vote length in " + file);
            }
            String vote = null;
            if (voteLength >= 0) {
                byte[] bytes = new byte[voteLength];
                buffer.get(bytes);
                vote = new String(bytes, StandardCharsets.UTF_8);
            }
            int expected = checksum(buffer.array(), buffer.position());
            if (buffer.getInt() != expected || buffer.hasRemaining()) {
                throw new IllegalStateException("corrupt state file: " + file);
            }
            this.currentTerm = term;
            this.votedFor = vote;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void syncDirectory(Path directory) {
        try (var channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException e) {
            // Some platforms cannot open a directory for syncing; the rename is still atomic there.
        }
    }

    private static int checksum(byte[] bytes, int length) {
        var crc = new CRC32();
        crc.update(bytes, 0, length);
        return (int) crc.getValue();
    }
}
