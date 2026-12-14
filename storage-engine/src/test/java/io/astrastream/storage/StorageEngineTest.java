package io.astrastream.storage;

import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.api.StoredRecord;
import io.astrastream.storage.config.StorageConfig;
import io.astrastream.storage.config.SyncPolicy;
import io.astrastream.storage.exception.RecordTooLargeException;
import io.astrastream.storage.exception.StoreLockedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.*;

class StorageEngineTest {
    @TempDir Path directory;

    static StorageConfig config(Path dir, long segment, int limit, int interval) {
        return new StorageConfig(dir, segment, limit, interval, SyncPolicy.MANUAL, true);
    }

    static Path segment(Path dir, long base, String extension) {
        return dir.resolve(String.format(Locale.ROOT, "%020d.%s", base, extension));
    }

    @Test void binaryKeyAndValueWithDefensiveCopies() throws Exception {
        try (var store = StorageEngine.open(config(directory, 1024, 512, 2))) {
            var key = new byte[]{0, -1, 2};
            var value = new byte[]{-128, 0, 127};
            assertEquals(0, store.append(key, value));
            key[0] = 33;
            value[0] = 33;
            var record = store.read(0).orElseThrow();
            assertArrayEquals(new byte[]{0, -1, 2}, record.key());
            assertArrayEquals(new byte[]{-128, 0, 127}, record.value());
            assertTrue(record.timestampMillis() > 0);
            record.value()[0] = 33;
            assertEquals(-128, record.value()[0]);
            assertTrue(store.read(1).isEmpty());
        }
    }

    @Test void emptyValueNullAndEmptyKeysAreDistinct() throws Exception {
        try (var store = StorageEngine.open(config(directory, 100, 100, 2))) {
            store.append(null, new byte[0]);
            store.append(new byte[0], new byte[0]);
            var records = store.readFrom(0, 100);
            assertNull(records.get(0).key());
            assertEquals(0, records.get(0).value().length);
            assertArrayEquals(new byte[0], records.get(1).key());
            assertTrue(store.readFrom(0, 0).isEmpty());
        }
    }

    @Test void recordAtExactLimitRollsWithoutSplittingAndOversizeConsumesNoOffset() throws Exception {
        try (var store = StorageEngine.open(config(directory, 2048, 2048, 3))) {
            assertEquals(0, store.append(null, new byte[2004]));
            assertThrows(RecordTooLargeException.class, () -> store.append(new byte[1], new byte[2004]));
            assertEquals(1, store.append(null, new byte[2004]));
            assertEquals(2048, Files.size(segment(directory, 0, "log")));
            assertEquals(2048, Files.size(segment(directory, 1, "log")));
            assertEquals(List.of(0L, 1L), store.readFrom(0, 3).stream().map(StoredRecord::offset).toList());
        }
    }

    @Test void seekFromSparseFloorAndReadAcrossSegmentsAfterReopen() throws Exception {
        var config = config(directory, 144, 144, 2);
        try (var store = StorageEngine.open(config)) {
            for (int i = 0; i < 12; i++) assertEquals(i, store.append(null, new byte[]{(byte) i}));
            assertEquals(32, Files.size(segment(directory, 0, "index")));
            var positions = ByteBuffer.wrap(Files.readAllBytes(segment(directory, 0, "index")));
            assertEquals(0, positions.getLong());
            assertEquals(0, positions.getLong());
            assertEquals(2, positions.getLong());
            assertEquals(90, positions.getLong());
        }
        try (var store = StorageEngine.open(config)) {
            assertEquals(List.of(1L, 2L, 3L, 4L), store.readFrom(1, 4).stream().map(StoredRecord::offset).toList());
            assertEquals(10, store.read(10).orElseThrow().value()[0]);
            assertEquals(12, store.append(null, new byte[]{12}));
            store.force();
        }
    }

    @Test void indexIsRebuiltWhenMissingOrMisleadingButSameSize() throws Exception {
        var config = config(directory, 140, 140, 2);
        try (var store = StorageEngine.open(config)) {
            for (int i = 0; i < 6; i++) store.append(null, new byte[]{(byte) i});
        }
        var first = segment(directory, 0, "index");
        var second = segment(directory, 3, "index");
        byte[] good = Files.readAllBytes(second);
        Files.delete(first);
        byte[] bad = good.clone();
        bad[15] = 7;
        Files.write(second, bad);
        try (var store = StorageEngine.open(config)) {
            assertEquals(5, store.read(5).orElseThrow().value()[0]);
            assertEquals(32, Files.size(first));
            assertArrayEquals(good, Files.readAllBytes(second));
        }
    }

    @Test void invalidConfigurationInputAndLifecycle() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> config(directory, 1024, 43, 1));
        assertThrows(IllegalArgumentException.class, () -> config(directory, 100, 101, 1));
        assertThrows(IllegalArgumentException.class, () -> config(directory, 100, 100, 0));
        assertThrows(IllegalArgumentException.class, () -> config(directory, Integer.MAX_VALUE, Integer.MAX_VALUE, 1));
        assertThrows(IOException.class, () -> StorageEngine.open(
                new StorageConfig(directory.resolve("absent"), 512, 512, 1, SyncPolicy.MANUAL, false)));
        var config = config(directory.resolve("created"), 100, 100, 1);
        var store = StorageEngine.open(config);
        assertThrows(IllegalArgumentException.class, () -> store.read(-1));
        assertThrows(IllegalArgumentException.class, () -> store.readFrom(0, -1));
        assertThrows(IllegalArgumentException.class, () -> store.readFrom(0, 10_001));
        assertThrows(NullPointerException.class, () -> store.append(null, null));
        assertThrows(StoreLockedException.class, () -> StorageEngine.open(config));
        store.close();
        store.close();
        assertThrows(IllegalStateException.class, () -> store.read(0));
        assertThrows(IllegalStateException.class, () -> store.append(null, new byte[0]));
        assertThrows(IllegalStateException.class, store::force);
        try (var reopened = StorageEngine.open(config)) {
            assertEquals(0, reopened.append(null, new byte[0]));
        }
    }

    @Test void appendIoFailureRequiresReopenAndDoesNotLoseEarlierRecord() throws Exception {
        var config = config(directory, 44, 44, 1);
        try (var store = StorageEngine.open(config)) {
            assertEquals(0, store.append(null, new byte[0]));
            // Make the rollover target unwritable without modifying any existing committed segment.
            Files.createDirectory(segment(directory, 1, "log"));
            assertThrows(IOException.class, () -> store.append(null, new byte[0]));
            var error = assertThrows(IOException.class, () -> store.read(0));
            assertTrue(error.getMessage().contains("close and reopen"));
            Files.delete(segment(directory, 1, "log"));
        }
        try (var store = StorageEngine.open(config)) {
            assertTrue(store.read(0).isPresent());
            assertEquals(1, store.append(null, new byte[0]));
        }
    }
}
