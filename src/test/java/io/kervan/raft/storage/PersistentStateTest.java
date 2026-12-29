package io.kervan.raft.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PersistentStateTest {

    @TempDir
    Path dir;

    private Path file() {
        return dir.resolve("state");
    }

    @Test
    void freshStateIsTermZeroWithoutVote() {
        var state = FilePersistentState.open(file());
        assertEquals(0, state.currentTerm());
        assertNull(state.votedFor());
    }

    @Test
    void survivesReopen() {
        FilePersistentState.open(file()).save(3, "n2");
        var state = FilePersistentState.open(file());
        assertEquals(3, state.currentTerm());
        assertEquals("n2", state.votedFor());
    }

    @Test
    void storesMissingVote() {
        var state = FilePersistentState.open(file());
        state.save(1, "n1");
        state.save(2, null);
        var reopened = FilePersistentState.open(file());
        assertEquals(2, reopened.currentTerm());
        assertNull(reopened.votedFor());
    }

    @Test
    void leavesNoTemporaryFileBehind() throws IOException {
        FilePersistentState.open(file()).save(1, "n1");
        try (var files = Files.list(dir)) {
            assertEquals(1, files.count());
        }
    }

    @Test
    void refusesCorruptFile() throws IOException {
        FilePersistentState.open(file()).save(5, "n3");
        byte[] bytes = Files.readAllBytes(file());
        bytes[3] ^= 1;
        Files.write(file(), bytes);
        assertThrows(IllegalStateException.class, () -> FilePersistentState.open(file()));
        Files.write(file(), new byte[] {1, 2});
        assertThrows(IllegalStateException.class, () -> FilePersistentState.open(file()));
    }

    @Test
    void termNeverGoesBack() {
        for (PersistentState state : new PersistentState[] {
                FilePersistentState.open(file()), new MemoryPersistentState()}) {
            state.save(4, null);
            assertThrows(IllegalArgumentException.class, () -> state.save(3, null));
            assertEquals(4, state.currentTerm());
        }
    }

    @Test
    void voteCannotMoveWithinATerm() {
        for (PersistentState state : new PersistentState[] {
                FilePersistentState.open(file()), new MemoryPersistentState()}) {
            state.save(2, "n1");
            state.save(2, "n1");
            assertThrows(IllegalArgumentException.class, () -> state.save(2, "n2"));
            assertThrows(IllegalArgumentException.class, () -> state.save(2, null));
            state.save(3, "n2");
            assertEquals("n2", state.votedFor());
        }
    }
}
