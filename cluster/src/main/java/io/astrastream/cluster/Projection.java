package io.astrastream.cluster;

import io.astrastream.broker.core.Models.Batch;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import io.astrastream.broker.protocol.Wire;
import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.api.StoredRecord;
import io.astrastream.storage.config.StorageConfig;
import io.astrastream.storage.config.SyncPolicy;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;

final class Projection implements Closeable {
    static final byte[] NOOP = new byte[0];
    private final StorageEngine store;
    private long next;

    Projection(Path dir) throws IOException {
        store = StorageEngine.open(new StorageConfig(dir, 32L << 20, ClusterConfig.MAX_EVENT_BYTES + 52,
                64, SyncPolicy.ALWAYS, true));
    }

    static byte[] command(long timestamp, byte[] key, byte[] value) throws BrokerException {
        if (value == null) throw new BrokerException(Status.INVALID_REQUEST, "Value is required");
        if (value.length + (key == null ? 0L : key.length) > ClusterConfig.MAX_EVENT_BYTES)
            throw new BrokerException(Status.RECORD_TOO_LARGE, "Cluster event exceeds 1 MiB");
        return new Wire.Writer().i64(timestamp).blobPair(key, value).finish();
    }

    static void validate(byte[] command) throws IOException {
        if (command.length != 0) decode(command);
    }

    private record Event(long timestamp, byte[] key, byte[] value) { }

    private static Event decode(byte[] command) throws IOException {
        var reader = new Wire.Reader(command);
        long timestamp = reader.i64();
        var blobs = reader.blobs(ClusterConfig.MAX_EVENT_BYTES);
        reader.end();
        if (timestamp < 0) throw new IOException("Bad event timestamp");
        return new Event(timestamp, blobs.key(), blobs.value());
    }

    long apply(byte[] command) throws IOException {
        if (command.length == 0) return -1;
        Event event = decode(command);
        byte[] envelope = ByteBuffer.allocate(8 + event.value.length).putLong(event.timestamp).put(event.value).array();
        long offset = next;
        var existing = store.read(offset);
        if (existing.isPresent()) {
            var found = existing.orElseThrow();
            if (!Arrays.equals(found.key(), event.key) || !Arrays.equals(found.value(), envelope))
                throw new IOException("Committed projection does not match Raft command: " + offset);
        } else if (store.append(event.key, envelope) != offset) {
            throw new IOException("Unexpected projection offset");
        }
        next++;
        return offset;
    }

    void verifyNoUncommittedTail() throws IOException {
        if (store.read(next).isPresent()) throw new IOException("Projection contains events outside committed Raft prefix");
    }

    Batch fetch(long offset, int maxMessages, int maxBytes) throws IOException {
        if (offset < 0 || offset > next) throw new BrokerException(Status.OFFSET_OUT_OF_RANGE, "Offset outside partition");
        if (maxMessages < 1 || maxMessages > 256 || maxBytes < 1 || maxBytes > (4 << 20))
            throw new BrokerException(Status.INVALID_REQUEST, "FETCH limits outside cluster configuration");
        var result = new ArrayList<StoredRecord>();
        long cursor = offset;
        while (cursor < next && result.size() < maxMessages) {
            var found = store.read(cursor).orElseThrow(() -> new IOException("Missing projected record"));
            byte[] key = found.key(), envelope = found.value();
            if (envelope.length < 8) throw new IOException("Invalid projected timestamp");
            int bytes = 24 + (key == null ? 0 : key.length) + envelope.length - 8;
            if (bytes > maxBytes) {
                if (result.isEmpty()) throw new BrokerException(Status.FETCH_LIMIT_TOO_SMALL, "First record does not fit");
                break;
            }
            maxBytes -= bytes;
            result.add(new StoredRecord(cursor, ByteBuffer.wrap(envelope).getLong(), key,
                    Arrays.copyOfRange(envelope, 8, envelope.length)));
            cursor++;
        }
        return new Batch(next, cursor, result);
    }

    @Override public void close() throws IOException { store.close(); }
}
