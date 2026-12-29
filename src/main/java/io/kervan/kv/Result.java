package io.kervan.kv;

/**
 * The outcome of applying a command. For GET it holds the current value, for PUT
 * and DELETE the value the key had before the command, so a client can tell
 * whether its write replaced or removed anything.
 */
public record Result(boolean found, String value) {

    private static final Result ABSENT = new Result(false, null);

    public Result {
        if (found == (value == null)) {
            throw new IllegalArgumentException("found must match value presence");
        }
    }

    public static Result of(String valueOrNull) {
        return valueOrNull == null ? ABSENT : new Result(true, valueOrNull);
    }

    public static Result absent() {
        return ABSENT;
    }
}
