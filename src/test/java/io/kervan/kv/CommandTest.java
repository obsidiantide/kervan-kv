package io.kervan.kv;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class CommandTest {

    @Test
    void roundTripsEveryCommandType() {
        List<Command> commands = List.of(
                new Command.Put("key", "value"),
                new Command.Put("", ""),
                new Command.Put("ключ", "değer ✓"),
                new Command.Get("key"),
                new Command.Delete("key"));
        for (Command command : commands) {
            assertEquals(command, Command.decode(command.encode()));
        }
    }

    @Test
    void encodingIsStable() {
        byte[] expected = {1, 0, 0, 0, 1, 'a', 0, 0, 0, 2, 'b', 'c'};
        assertArrayEquals(expected, new Command.Put("a", "bc").encode());
    }

    @Test
    void rejectsUnknownType() {
        assertThrows(IllegalArgumentException.class, () -> Command.decode(new byte[] {9, 0, 0, 0, 0}));
    }

    @Test
    void rejectsTruncatedInput() {
        byte[] full = new Command.Put("key", "value").encode();
        for (int length = 0; length < full.length; length++) {
            byte[] prefix = Arrays.copyOf(full, length);
            assertThrows(IllegalArgumentException.class, () -> Command.decode(prefix), "length " + length);
        }
    }

    @Test
    void rejectsTrailingBytes() {
        byte[] full = new Command.Get("k").encode();
        byte[] longer = Arrays.copyOf(full, full.length + 1);
        assertThrows(IllegalArgumentException.class, () -> Command.decode(longer));
    }

    @Test
    void rejectsNullFields() {
        assertThrows(NullPointerException.class, () -> new Command.Put("k", null));
        assertThrows(NullPointerException.class, () -> new Command.Get(null));
    }
}
