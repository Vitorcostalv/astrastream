package io.astrastream.broker.network;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.client.BrokerClient;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import io.astrastream.storage.api.StoredRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class BrokerIntegrationTest {
    @TempDir Path directory;

    private BrokerConfig config() {
        return new BrokerConfig("127.0.0.1", 0, directory, 65536, 512, 512, 4,
                4, 16, 32, 20_000, 15_000, 128, 512);
    }

    static void status(Status status, org.junit.jupiter.api.function.Executable action) {
        assertEquals(status, assertThrows(BrokerException.class, action).status());
    }

    @Test void topicLifecycleAndCaseInsensitiveDistinctNames() throws Exception {
        try (var broker = BrokerServer.start(config()); var client = new BrokerClient("127.0.0.1", broker.port())) {
            client.ping();
            assertEquals(BrokerServer.State.RUNNING, broker.state());
            assertTrue(broker.activeConnections() > 0);
            assertEquals(List.of(), client.listTopics());
            var info = client.createTopic("Payments", 3);
            assertEquals(3, info.partitions());
            assertTrue(info.createdAtMillis() > 0);
            assertEquals(info, client.describeTopic("PAYMENTS"));
            status(Status.TOPIC_ALREADY_EXISTS, () -> client.createTopic("payments", 2));
            status(Status.TOPIC_NOT_FOUND, () -> client.describeTopic("unknown"));
            client.createTopic("alerts-v2_x.y", 2);
            assertEquals(List.of("alerts-v2_x.y", "Payments"), client.listTopics().stream().map(t -> t.name()).toList());
            for (int i = 0; i < 3; i++)
                assertTrue(Files.isDirectory(directory.resolve("topics/Payments/partitions/0000000" + i)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", ".", "..", "../x", "a/b", "a\\b", "emoji_😀", "CON", "nul.log", ".Staging-test", "x.", "a:b"})
    void rejectsInvalidNames(String name) throws Exception {
        try (var broker = BrokerServer.start(config()); var c = new BrokerClient("127.0.0.1", broker.port())) {
            status(Status.INVALID_TOPIC, () -> c.createTopic(name, 1));
            c.ping();
            assertTrue(c.listTopics().isEmpty());
        }
    }

    @Test void largeNameBoundsAndPartitionCapacity() throws Exception {
        try (var broker = BrokerServer.start(config()); var c = new BrokerClient("127.0.0.1", broker.port())) {
            status(Status.INVALID_TOPIC, () -> c.createTopic("x".repeat(250), 1));
            status(Status.INVALID_PARTITION, () -> c.createTopic("max", 65));
            status(Status.INVALID_PARTITION, () -> c.createTopic("zero", 0));
            c.createTopic("first", 64);
            c.createTopic("second", 64);
            status(Status.OVERLOADED, () -> c.createTopic("third", 1));
            assertFalse(Files.exists(directory.resolve("topics/third")));
        }
    }

    @Test void produceExplicitRoundRobinAndHashWithIndependentOffsets() throws Exception {
        try (var broker = BrokerServer.start(config());
             var a = new BrokerClient("127.0.0.1", broker.port()); var b = new BrokerClient("127.0.0.1", broker.port())) {
            a.createTopic("charging", 3);
            byte[] value = {0, -3, 8};
            var explicit = a.produce("charging", 2, null, value);
            assertEquals(2, explicit.partition());
            assertEquals(0, explicit.offset());
            assertEquals(0, b.produce("charging", null, null, value).partition());
            assertEquals(1, a.produce("charging", null, null, value).partition());
            assertEquals(2, b.produce("charging", null, null, value).partition());
            assertEquals(0, a.produce("charging", null, null, value).partition());
            byte[] key = {-128};
            int expected = Math.floorMod(Arrays.hashCode(key), 3);
            var first = a.produce("charging", null, key, value);
            var second = b.produce("charging", null, key, new byte[0]);
            assertEquals(expected, first.partition());
            assertEquals(expected, second.partition());
            assertEquals(first.offset() + 1, second.offset());
            var record = b.fetch("charging", expected, first.offset(), 2, 512).records().getFirst();
            assertArrayEquals(value, record.value());
            assertArrayEquals(key, record.key());
            assertEquals(first.timestampMillis(), record.timestampMillis());
            status(Status.INVALID_PARTITION, () -> a.produce("charging", -2, null, value));
            status(Status.INVALID_PARTITION, () -> a.produce("charging", 3, null, value));
            status(Status.RECORD_TOO_LARGE, () -> a.produce("charging", 0, null, new byte[469]));
            status(Status.RECORD_TOO_LARGE, () -> a.produce("charging", 0, null, new byte[9 << 20]));
            status(Status.TOPIC_NOT_FOUND, () -> a.produce("missing", 0, null, value));
        }
    }

    @Test void fetchBudgetsHighWatermarkOffsetContinuationAndNonDestructiveReads() throws Exception {
        try (var broker = BrokerServer.start(config()); var c = new BrokerClient("127.0.0.1", broker.port())) {
            c.createTopic("events", 2);
            for (int i = 0; i < 8; i++) c.produce("events", 0, null, new byte[16]);
            status(Status.FETCH_LIMIT_TOO_SMALL, () -> c.fetch("events", 0, 0, 8, 39));
            var one = c.fetch("events", 0, 0, 8, 79);
            assertEquals(1, one.nextOffset());
            assertEquals(8, one.highWatermark());
            assertEquals(0, one.records().getFirst().offset());
            var two = c.fetch("events", 0, one.nextOffset(), 2, 512);
            assertEquals(List.of(1L, 2L), two.records().stream().map(StoredRecord::offset).toList());
            assertEquals(3, two.nextOffset());
            assertEquals(0, c.fetch("events", 0, 0, 1, 40).records().getFirst().offset());
            assertTrue(c.fetch("events", 0, 8, 1, 512).records().isEmpty());
            assertEquals(0, c.fetch("events", 1, 0, 1, 512).highWatermark());
            status(Status.OFFSET_OUT_OF_RANGE, () -> c.fetch("events", 0, 9, 1, 512));
            status(Status.OFFSET_OUT_OF_RANGE, () -> c.fetch("events", 0, -1, 1, 512));
            status(Status.INVALID_PARTITION, () -> c.fetch("events", 2, 0, 1, 512));
            status(Status.INVALID_REQUEST, () -> c.fetch("events", 0, 0, 0, 512));
            status(Status.INVALID_REQUEST, () -> c.fetch("events", 0, 0, 1, 513));
        }
    }

    @SuppressWarnings("try")
    @Test void restartKeepsTopicsAndOffsetsAndReleasesLocks() throws Exception {
        try (var broker = BrokerServer.start(config()); var c = new BrokerClient("127.0.0.1", broker.port())) {
            assertThrows(IOException.class, () -> BrokerServer.start(config()));
            c.createTopic("events", 1);
            for (int i = 0; i < 21; i++) c.produce("events", 0, null, new byte[]{(byte) i});
        }
        try (var broker = BrokerServer.start(config()); var c = new BrokerClient("127.0.0.1", broker.port())) {
            assertEquals("events", c.listTopics().getFirst().name());
            var result = c.fetch("events", 0, 20, 2, 512);
            assertEquals(21, result.highWatermark());
            assertArrayEquals(new byte[]{20}, result.records().getFirst().value());
            assertEquals(21, c.produce("events", 0, null, new byte[0]).offset());
            broker.close();
            assertEquals(BrokerServer.State.STOPPED, broker.state());
        }
    }

    @Test void realStorageErrorReturnsNoAcknowledgmentAndDoesNotLeakPath() throws Exception {
        try (var broker = BrokerServer.start(config()); var client = new BrokerClient("127.0.0.1", broker.port())) {
            client.createTopic("disk", 2);
            assertEquals(0, client.produce("disk", 0, null, new byte[468]).offset());
            Path blocked = directory.resolve("topics/disk/partitions/00000000/00000000000000000001.log");
            Files.createDirectory(blocked);
            try {
                var error = assertThrows(BrokerException.class, () -> client.produce("disk", 0, null, new byte[]{0}));
                assertEquals(Status.INTERNAL_ERROR, error.status());
                assertEquals("Broker operation failed", error.getMessage());
                client.ping();
                assertEquals(0, client.produce("disk", 1, null, new byte[]{0}).offset());
            } finally { Files.delete(blocked); }
        }
        try (var broker = BrokerServer.start(config()); var client = new BrokerClient("127.0.0.1", broker.port())) {
            var original = client.fetch("disk", 0, 0, 2, 512);
            assertEquals(1, original.highWatermark());
            assertEquals(468, original.records().getFirst().value().length);
            assertEquals(1, client.produce("disk", 0, null, new byte[]{0}).offset());
        }
    }

    @Test void bindFailureDoesNotLeaveDirectoryInUse() throws Exception {
        try (var other = new ServerSocket(0)) {
            assertThrows(IOException.class, () -> BrokerServer.start(config().bind("127.0.0.1", other.getLocalPort())));
        }
        try (var broker = BrokerServer.start(config())) { assertTrue(broker.port() > 0); }
    }

    @Test void eightSocketWritersDeliverTwoThousandDurableRecordsOnSharedAndIndependentPartitions() throws Exception {
        Map<Integer, Map<Long, Integer>> actual = Map.of(0, new ConcurrentHashMap<>(), 1, new ConcurrentHashMap<>());
        try (var broker = BrokerServer.start(config()); var admin = new BrokerClient("127.0.0.1", broker.port())) {
            admin.createTopic("stress", 2);
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int worker = 0; worker < 8; worker++) {
                int index = worker;
                tasks.add(() -> {
                    try (var client = new BrokerClient("127.0.0.1", broker.port())) {
                        for (int i = 0; i < 250; i++) {
                            int value = index * 250 + i;
                            int p = index % 2;
                            var result = client.produce("stress", p, null, ByteBuffer.allocate(4).putInt(value).array());
                            assertNull(actual.get(p).put(result.offset(), value));
                        }
                    }
                    return null;
                });
            }
            var pool = Executors.newFixedThreadPool(tasks.size());
            try {
                for (var task : pool.invokeAll(tasks, 60, TimeUnit.SECONDS)) task.get();
            } finally { pool.shutdownNow(); }
        }
        try (var broker = BrokerServer.start(config()); var c = new BrokerClient("127.0.0.1", broker.port())) {
            for (int p : Set.of(0, 1)) {
                assertEquals(1000, actual.get(p).size());
                long next = 0;
                while (next < 1000) {
                    var fetched = c.fetch("stress", p, next, 128, 512);
                    assertEquals(1000, fetched.highWatermark());
                    assertTrue(fetched.nextOffset() > next);
                    for (var record : fetched.records()) {
                        assertEquals(next++, record.offset());
                        assertEquals(actual.get(p).get(record.offset()), ByteBuffer.wrap(record.value()).getInt());
                    }
                    assertEquals(next, fetched.nextOffset());
                }
            }
        }
    }
}
