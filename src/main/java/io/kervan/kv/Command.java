package io.kervan.kv;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * An operation on the key-value store. Commands are what the Raft log carries,
 * so each one has a compact binary form that survives a round trip to disk.
 */
public sealed interface Command {

    String key();

    record Put(String key, String value) implements Command {
        public Put {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
        }
    }

    record Get(String key) implements Command {
        public Get {
            Objects.requireNonNull(key, "key");
        }
    }

    record Delete(String key) implements Command {
        public Delete {
            Objects.requireNonNull(key, "key");
        }
    }

    byte PUT = 1;
    byte GET = 2;
    byte DELETE = 3;

    default byte[] encode() {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            switch (this) {
                case Put put -> {
                    out.writeByte(PUT);
                    writeString(out, put.key());
                    writeString(out, put.value());
                }
                case Get get -> {
                    out.writeByte(GET);
                    writeString(out, get.key());
                }
                case Delete delete -> {
                    out.writeByte(DELETE);
                    writeString(out, delete.key());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static Command decode(byte[] data) {
        try (var in = new DataInputStream(new ByteArrayInputStream(data))) {
            byte type = in.readByte();
            Command command = switch (type) {
                case PUT -> new Put(readString(in), readString(in));
                case GET -> new Get(readString(in));
                case DELETE -> new Delete(readString(in));
                default -> throw new IllegalArgumentException("unknown command type " + type);
            };
            if (in.available() > 0) {
                throw new IllegalArgumentException("trailing bytes after command");
            }
            return command;
        } catch (EOFException e) {
            throw new IllegalArgumentException("truncated command", e);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void writeString(DataOutputStream out, String s) throws IOException {
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(utf8.length);
        out.write(utf8);
    }

    private static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > in.available()) {
            throw new IllegalArgumentException("bad string length " + length);
        }
        return new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }
}
