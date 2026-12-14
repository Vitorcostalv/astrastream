package io.astrastream.broker.core;

import io.astrastream.broker.core.Models.Batch;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.api.StoredRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;

final class Partition implements AutoCloseable {
    private final StorageEngine store;
    private final ReentrantReadWriteLock guard = new ReentrantReadWriteLock(true);
    private long end;
    private IOException failure;

    Partition(StorageEngine store) throws IOException {
        this.store = store;
        try { end = findEnd(store); }
        catch (IOException | RuntimeException ex) {
            try { store.close(); } catch (IOException cleanup) { ex.addSuppressed(cleanup); }
            throw ex;
        }
    }

    private static long findEnd(StorageEngine store) throws IOException {
        if (store.read(0).isEmpty()) return 0;
        long low = 0, high = 1;
        while (high != Long.MAX_VALUE && store.read(high).isPresent()) {
            low = high;
            high = high > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : high * 2;
        }
        while (high - low > 1) {
            long mid = low + (high - low) / 2;
            if (store.read(mid).isPresent()) low = mid;
            else high = mid;
        }
        return high;
    }

    StoredRecord append(byte[] key, byte[] value) throws IOException {
        guard.writeLock().lock();
        try {
            check();
            try {
                long offset = store.append(key, value);
                if (offset != end) throw new IOException("Unexpected storage offset");
                end = offset + 1;
                return store.read(offset).orElseThrow(() -> new IOException("Missing appended record"));
            } catch (IOException ex) { failure = ex; throw ex; }
        } finally { guard.writeLock().unlock(); }
    }

    Batch fetch(long offset, int limit, int bytes) throws IOException {
        guard.readLock().lock();
        try {
            check();
            if (offset > end || offset < 0)
                throw new BrokerException(Status.OFFSET_OUT_OF_RANGE, "Offset is outside this partition");
            List<StoredRecord> records = new ArrayList<>();
            long next = offset;
            while (next < end && records.size() < limit) {
                var record = store.read(next).orElseThrow(() -> new IOException("Missing committed record"));
                byte[] key = record.key();
                long encoded = 24L + (key == null ? 0 : key.length) + record.value().length;
                if (encoded > bytes) {
                    if (records.isEmpty()) throw new BrokerException(Status.FETCH_LIMIT_TOO_SMALL, "First record does not fit");
                    break;
                }
                bytes -= (int) encoded;
                records.add(record);
                next++;
            }
            return new Batch(end, next, records);
        } finally { guard.readLock().unlock(); }
    }

    private void check() throws IOException {
        if (failure != null) throw new IOException("Partition requires reopening", failure);
    }

    @Override public void close() throws IOException {
        guard.writeLock().lock();
        try { store.close(); } finally { guard.writeLock().unlock(); }
    }
}
