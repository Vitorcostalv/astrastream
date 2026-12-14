package io.astrastream.storage;

import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.codec.RecordCodec;
import io.astrastream.storage.exception.CorruptLogException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static io.astrastream.storage.StorageEngineTest.*;
import static java.nio.file.StandardOpenOption.APPEND;
import static org.junit.jupiter.api.Assertions.*;

class RecoveryTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(ints = {1, 11, 35, 39, 40, 44, 50})
    void onlyTruncatesPlausibleTornTailOnActiveSegment(int bytes) throws Exception {
        var config = config(directory, 200, 200, 2);
        try (var store = StorageEngine.open(config)) {
            assertEquals(0, store.append(null, new byte[]{42}));
        }
        Path log = segment(directory, 0, "log");
        byte[] intact = Files.readAllBytes(log);
        ByteBuffer encoded = RecordCodec.encode(1, 0, null, new byte[10], 200);
        Files.write(log, Arrays.copyOf(encoded.array(), bytes), APPEND);
        try (var store = StorageEngine.open(config)) {
            assertArrayEquals(intact, Files.readAllBytes(log));
            assertEquals(42, store.read(0).orElseThrow().value()[0]);
            assertTrue(store.read(1).isEmpty());
            assertEquals(1, store.append(null, new byte[0]));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 5, 8, 12, 28, 36, 40, 44})
    void corruptCompleteRecordFailsWithoutTruncation(int changedByte) throws Exception {
        var config = config(directory, 200, 200, 1);
        try (var store = StorageEngine.open(config)) {
            store.append(null, new byte[]{42});
        }
        Path log = segment(directory, 0, "log");
        byte[] corrupted = Files.readAllBytes(log);
        corrupted[changedByte] ^= 1;
        Files.write(log, corrupted);
        assertThrows(CorruptLogException.class, () -> StorageEngine.open(config));
        assertArrayEquals(corrupted, Files.readAllBytes(log));
    }

    @Test void detectsCompleteMiddleCorruptionWithoutDeletingFollowingRecords() throws Exception {
        var config = config(directory, 200, 200, 1);
        try (var store = StorageEngine.open(config)) {
            for (int i = 0; i < 3; i++) store.append(null, new byte[]{(byte) i});
        }
        var log = segment(directory, 0, "log");
        var corrupt = Files.readAllBytes(log);
        corrupt[45 + 40] ^= 1;
        Files.write(log, corrupt);
        assertThrows(CorruptLogException.class, () -> StorageEngine.open(config));
        assertArrayEquals(corrupt, Files.readAllBytes(log));
    }

    @Test void neverTruncatesSealedSegmentAndDetectsMissingSegment() throws Exception {
        var config = config(directory, 45, 45, 1);
        try (var store = StorageEngine.open(config)) {
            store.append(null, new byte[]{42});
            store.append(null, new byte[]{43});
        }
        Path sealed = segment(directory, 0, "log");
        byte[] torn = Arrays.copyOf(Files.readAllBytes(sealed), 41);
        Files.write(sealed, torn);
        assertThrows(CorruptLogException.class, () -> StorageEngine.open(config));
        assertArrayEquals(torn, Files.readAllBytes(sealed));
        Files.delete(sealed);
        assertThrows(CorruptLogException.class, () -> StorageEngine.open(config));
    }

    @Test void unexpectedBytesAtTailAreNotSilentlyRemoved() throws Exception {
        var config = config(directory, 200, 200, 1);
        try (var store = StorageEngine.open(config)) {
            store.append(null, new byte[]{42});
        }
        Path log = segment(directory, 0, "log");
        Files.write(log, new byte[]{0}, APPEND);
        assertThrows(CorruptLogException.class, () -> StorageEngine.open(config));
        assertEquals(46, Files.size(log));
    }
}
