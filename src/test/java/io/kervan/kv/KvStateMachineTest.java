package io.kervan.kv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class KvStateMachineTest {

    private final KvStateMachine sm = new KvStateMachine();

    @Test
    void getOfMissingKeyIsAbsent() {
        assertEquals(Result.absent(), sm.apply(1, new Command.Get("a")));
    }

    @Test
    void putReturnsPreviousValue() {
        assertEquals(Result.absent(), sm.apply(1, new Command.Put("a", "1")));
        assertEquals(Result.of("1"), sm.apply(2, new Command.Put("a", "2")));
        assertEquals(Result.of("2"), sm.apply(3, new Command.Get("a")));
    }

    @Test
    void deleteReturnsRemovedValue() {
        sm.apply(1, new Command.Put("a", "1"));
        assertEquals(Result.of("1"), sm.apply(2, new Command.Delete("a")));
        assertEquals(Result.absent(), sm.apply(3, new Command.Delete("a")));
        assertEquals(Result.absent(), sm.apply(4, new Command.Get("a")));
        assertEquals(0, sm.size());
    }

    @Test
    void emptyValueIsStillAValue() {
        sm.apply(1, new Command.Put("a", ""));
        assertEquals(Result.of(""), sm.apply(2, new Command.Get("a")));
    }

    @Test
    void tracksLastApplied() {
        assertEquals(0, sm.lastApplied());
        sm.apply(1, new Command.Put("a", "1"));
        sm.apply(2, new Command.Get("a"));
        assertEquals(2, sm.lastApplied());
    }

    @Test
    void rejectsGapsAndReplays() {
        sm.apply(1, new Command.Put("a", "1"));
        assertThrows(IllegalStateException.class, () -> sm.apply(3, new Command.Get("a")));
        assertThrows(IllegalStateException.class, () -> sm.apply(1, new Command.Get("a")));
        assertEquals(1, sm.lastApplied());
    }

    @Test
    void matchesHashMapOnRandomOperations() {
        var random = new Random(42);
        var reference = new HashMap<String, String>();
        for (long index = 1; index <= 10_000; index++) {
            String key = "k" + random.nextInt(50);
            Command command = switch (random.nextInt(3)) {
                case 0 -> new Command.Put(key, "v" + random.nextInt(1000));
                case 1 -> new Command.Get(key);
                default -> new Command.Delete(key);
            };
            assertEquals(applyTo(reference, command), sm.apply(index, command), "at index " + index);
        }
        assertEquals(reference.size(), sm.size());
    }

    private static Result applyTo(Map<String, String> map, Command command) {
        return switch (command) {
            case Command.Put put -> Result.of(map.put(put.key(), put.value()));
            case Command.Get get -> Result.of(map.get(get.key()));
            case Command.Delete delete -> Result.of(map.remove(delete.key()));
        };
    }

    @Test
    void contentsIsASnapshot() {
        sm.apply(1, new Command.Put("a", "1"));
        Map<String, String> before = sm.contents();
        sm.apply(2, new Command.Put("b", "2"));
        assertEquals(Map.of("a", "1"), before);
        assertEquals(Map.of("a", "1", "b", "2"), sm.contents());
    }
}
