package io.astrastream.storage.core;

import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.api.StoredRecord;
import io.astrastream.storage.codec.RecordCodec;
import io.astrastream.storage.config.StorageConfig;
import io.astrastream.storage.config.SyncPolicy;
import io.astrastream.storage.exception.StoreLockedException;
import io.astrastream.storage.index.SparseIndex.Entry;
import io.astrastream.storage.recovery.LogRecovery;
import io.astrastream.storage.segment.Segment;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static java.nio.file.StandardOpenOption.*;

public final class SegmentedLog implements StorageEngine {
    private static final int MAX_BATCH = 10_000;

    private final StorageConfig config;
    private final FileChannel lockChannel;
    private final FileLock directoryLock;
    private final ReentrantReadWriteLock guard = new ReentrantReadWriteLock(true);
    private final NavigableMap<Long, Segment> segments = new TreeMap<>();
    private FileChannel activeData;
    private FileChannel activeIndex;
    private Segment active;
    private boolean closed;
    private IOException writeFailure;

    private SegmentedLog(StorageConfig config, FileChannel lockChannel, FileLock directoryLock) {
        this.config = config;
        this.lockChannel = lockChannel;
        this.directoryLock = directoryLock;
    }

    public static StorageEngine open(StorageConfig config) throws IOException {
        Objects.requireNonNull(config, "config");
        if (config.createDirectory()) Files.createDirectories(config.directory());
        var lockChannel = FileChannel.open(config.directory().resolve(".storage.lock"),
                CREATE, WRITE, LinkOption.NOFOLLOW_LINKS);
        try {
            FileLock lock;
            try { lock = lockChannel.tryLock(); }
            catch (OverlappingFileLockException ex) { throw busy(config, ex); }
            if (lock == null) throw busy(config, null);
            var store = new SegmentedLog(config, lockChannel, lock);
            try {
                for (Segment segment : LogRecovery.scan(config)) store.segments.put(segment.base, segment);
                if (store.segments.isEmpty()) store.createActive(0);
                else store.activate(store.segments.lastEntry().getValue());
                return store;
            } catch (IOException | RuntimeException ex) {
                closeSuppressed(store.activeIndex, ex);
                closeSuppressed(store.activeData, ex);
                closeSuppressed(lock, ex);
                throw ex;
            }
        } catch (IOException | RuntimeException ex) {
            closeSuppressed(lockChannel, ex);
            throw ex;
        }
    }

    private static StoreLockedException busy(StorageConfig config, RuntimeException cause) {
        return new StoreLockedException("Storage is already open: " + config.directory(), cause);
    }

    private void activate(Segment segment) throws IOException {
        activeData = FileChannel.open(segment.log, READ, WRITE, LinkOption.NOFOLLOW_LINKS);
        activeIndex = FileChannel.open(segment.indexPath, WRITE, LinkOption.NOFOLLOW_LINKS);
        active = segment;
    }

    private void createActive(long base) throws IOException {
        var segment = new Segment(config.directory(), base);
        // Never overwrite a log. A stale auxiliary index is safe to rebuild.
        activeData = FileChannel.open(segment.log, CREATE_NEW, READ, WRITE, LinkOption.NOFOLLOW_LINKS);
        segment.index.ensureOnDisk(segment.indexPath);
        activeIndex = FileChannel.open(segment.indexPath, WRITE, LinkOption.NOFOLLOW_LINKS);
        segments.put(base, segment);
        active = segment;
    }

    @Override public long append(byte[] key, byte[] value) throws IOException {
        guard.writeLock().lock();
        try {
            ensureUsable();
            long offset = active.nextOffset;
            if (offset == Long.MAX_VALUE) throw new IOException("Offset space exhausted");
            var encoded = RecordCodec.encode(offset, System.currentTimeMillis(), key, value, config.maxRecordBytes());
            int size = encoded.remaining();
            try {
                if (size > config.maxSegmentBytes() - active.endBytes) {
                    activeData.force(true);
                    activeIndex.close();
                    activeData.close();
                    createActive(offset);
                }
                long pos = active.endBytes;
                RecordCodec.writeFully(activeData, encoded, pos);
                if ((offset - active.base) % config.indexInterval() == 0)
                    active.index.append(activeIndex, new Entry(offset, pos));
                if (config.syncPolicy() == SyncPolicy.ALWAYS) activeData.force(true);
                active.endBytes += size;
                active.nextOffset++;
                return offset;
            } catch (IOException ex) {
                writeFailure = ex;
                throw ex;
            }
        } finally {
            guard.writeLock().unlock();
        }
    }

    @Override public Optional<StoredRecord> read(long offset) throws IOException {
        return readFrom(offset, 1).stream().findFirst();
    }

    @Override public List<StoredRecord> readFrom(long offset, int limit) throws IOException {
        if (offset < 0 || limit < 0 || limit > MAX_BATCH)
            throw new IllegalArgumentException("Require nonnegative offset and limit between 0 and " + MAX_BATCH);
        guard.readLock().lock();
        try {
            ensureUsable();
            if (limit == 0 || offset >= active.nextOffset) return List.of();
            var first = segments.floorEntry(offset).getValue();
            List<StoredRecord> result = new ArrayList<>(limit);
            for (Segment segment : segments.tailMap(first.base, true).values()) {
                long target = Math.max(offset, segment.base);
                if (target >= segment.nextOffset) continue;
                Entry entry = segment.index.floor(target);
                long pos = entry.position();
                long current = entry.offset();
                try (FileChannel channel = FileChannel.open(segment.log, READ, LinkOption.NOFOLLOW_LINKS)) {
                    while (pos < segment.endBytes && result.size() < limit) {
                        var decoded = RecordCodec.decode(channel, pos, segment.endBytes, config.maxRecordBytes(), current);
                        if (current >= target) result.add(decoded.record());
                        pos += decoded.size();
                        current++;
                    }
                }
                if (result.size() == limit) break;
            }
            return List.copyOf(result);
        } finally {
            guard.readLock().unlock();
        }
    }

    @Override public void force() throws IOException {
        guard.writeLock().lock();
        try {
            ensureUsable();
            try { activeData.force(true); }
            catch (IOException ex) { writeFailure = ex; throw ex; }
        } finally { guard.writeLock().unlock(); }
    }

    @Override public void close() throws IOException {
        guard.writeLock().lock();
        try {
            if (closed) return;
            closed = true;
            IOException failure = null;
            try { if (writeFailure == null) activeData.force(true); }
            catch (IOException ex) { failure = ex; }
            // Close every resource even if forcing or a previous close failed.
            for (var resource : List.<java.io.Closeable>of(activeIndex, activeData, directoryLock::release, lockChannel)) {
                try { resource.close(); }
                catch (IOException ex) {
                    if (failure == null) failure = ex;
                    else failure.addSuppressed(ex);
                }
            }
            if (failure != null) throw failure;
        } finally { guard.writeLock().unlock(); }
    }

    private void ensureUsable() throws IOException {
        if (closed) throw new IllegalStateException("Storage is closed");
        if (writeFailure != null)
            throw new IOException("Storage write failed; close and reopen to recover", writeFailure);
    }

    private static void closeSuppressed(AutoCloseable resource, Exception primary) {
        if (resource == null) return;
        try { resource.close(); }
        catch (Exception closeFailure) { primary.addSuppressed(closeFailure); }
    }
}
