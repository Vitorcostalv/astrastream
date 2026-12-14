package io.astrastream.broker.core;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.Models.TopicInfo;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.api.StoredRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class MetadataTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(ints = {0, 5, 7, 11, 22, 27})
    void refusesCorruptMetadataWithoutDeletingData(int position) throws Exception {
        var config = BrokerConfig.defaults(directory);
        try (var core = BrokerCore.open(config)) { core.create("events", 1); }
        Path meta = directory.resolve("topics/events/topic.meta");
        var data = Files.readAllBytes(meta);
        data[position] ^= 1;
        Files.write(meta, data);
        assertThrows(IOException.class, () -> BrokerCore.open(config));
        assertArrayEquals(data, Files.readAllBytes(meta));
    }

    @Test void refusesMissingPartitionOrLog() throws Exception {
        var config = BrokerConfig.defaults(directory);
        try (var core = BrokerCore.open(config)) { core.create("one", 1); }
        Path p = directory.resolve("topics/one/partitions/00000000");
        Files.delete(p.resolve("00000000000000000000.log"));
        assertThrows(IOException.class, () -> BrokerCore.open(config));
        Files.move(p, p.resolveSibling("elsewhere"));
        assertThrows(IOException.class, () -> BrokerCore.open(config));
    }

    @Test void ignoredStagingIsNotVisibleButCorruptPublicFolderFails() throws Exception {
        var config = BrokerConfig.defaults(directory);
        Files.createDirectories(directory.resolve("topics/.staging-test"));
        Files.writeString(directory.resolve("topics/.staging-test/topic.meta"), "partial");
        try (var core = BrokerCore.open(config)) { assertTrue(core.list().isEmpty()); }
        assertTrue(Files.exists(directory.resolve("topics/.staging-test/topic.meta")));
        Files.createDirectory(directory.resolve("topics/published"));
        assertThrows(IOException.class, () -> BrokerCore.open(config));
    }

    @Test void publishFailureReleasesLocksAndNeverReportsSuccess() throws Exception {
        var config = BrokerConfig.defaults(directory);
        try (var core = BrokerCore.open(config)) {
            Files.createDirectory(directory.resolve("topics/events"));
            assertThrows(IOException.class, () -> core.create("events", 2));
            assertEquals(Status.BROKER_UNAVAILABLE, assertThrows(BrokerException.class, core::list).status());
        }
        Files.delete(directory.resolve("topics/events"));
        try (var core = BrokerCore.open(config)) { assertEquals(2, core.create("events", 2).partitions()); }
    }

    @Test void metadataRejectsLengthAndNameMismatch() throws Exception {
        Path t = Files.createDirectory(directory.resolve("real"));
        TopicMetadata.write(t, new TopicInfo("other", 1, 0));
        assertThrows(IOException.class, () -> TopicMetadata.read(t));
        Files.write(t.resolve("topic.meta"), new byte[512]);
        assertThrows(IOException.class, () -> TopicMetadata.read(t));
    }

    @Test void partitionPoisonedOnStorageFailureAndNoAcknowledgedOffsetInvented() throws Exception {
        var fail = new StorageEngine() {
            @Override public long append(byte[] key, byte[] value) throws IOException { throw new IOException("failed"); }
            @Override public Optional<StoredRecord> read(long offset) { return Optional.empty(); }
            @Override public List<StoredRecord> readFrom(long offset, int limit) { return List.of(); }
            @Override public void force() { }
            @Override public void close() { }
        };
        try (var p = new Partition(fail)) {
            assertThrows(IOException.class, () -> p.append(null, new byte[0]));
            assertThrows(IOException.class, () -> p.fetch(0, 1, 128));
        }
    }
}
