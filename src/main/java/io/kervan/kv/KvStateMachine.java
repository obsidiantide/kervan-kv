package io.kervan.kv;

import java.util.HashMap;
import java.util.Map;

/** In-memory map from string keys to string values. Not thread-safe. */
public final class KvStateMachine implements StateMachine {

    private final Map<String, String> data = new HashMap<>();
    private long lastApplied;

    @Override
    public Result apply(long index, Command command) {
        if (index != lastApplied + 1) {
            throw new IllegalStateException(
                    "expected index " + (lastApplied + 1) + ", got " + index);
        }
        lastApplied = index;
        return switch (command) {
            case Command.Put put -> Result.of(data.put(put.key(), put.value()));
            case Command.Get get -> Result.of(data.get(get.key()));
            case Command.Delete delete -> Result.of(data.remove(delete.key()));
        };
    }

    @Override
    public long lastApplied() {
        return lastApplied;
    }

    public int size() {
        return data.size();
    }
}
