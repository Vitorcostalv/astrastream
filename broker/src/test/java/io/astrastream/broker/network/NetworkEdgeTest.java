package io.astrastream.broker.network;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.client.BrokerClient;
import io.astrastream.broker.protocol.Status;
import io.astrastream.broker.protocol.Wire;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static io.astrastream.broker.protocol.Wire.*;
import static org.junit.jupiter.api.Assertions.*;

class NetworkEdgeTest {
    @TempDir Path directory;
    private static final int MAX = 65_536;

    private BrokerConfig config(int clients, int idleMs, int requestMs) {
        return new BrokerConfig("127.0.0.1", 0, directory, MAX, 256, 512, 5,
                1, 1, clients, idleMs, requestMs, 100, 1024);
    }

    private static Socket raw(BrokerServer broker) throws IOException {
        var socket = new Socket("127.0.0.1", broker.port());
        socket.setSoTimeout(5000);
        return socket;
    }

    private static byte[] encode(int operation, long id, Writer payload) throws IOException {
        return Wire.encode(new Frame(operation, id, payload.finish()), MAX);
    }

    private static void expect(Socket socket, int op, long id, Status status) throws IOException {
        Frame response = Wire.read(new DataInputStream(socket.getInputStream()), MAX);
        assertEquals(id, response.id());
        assertEquals(op | RESPONSE, response.operation());
        var reader = new Reader(response.payload());
        assertEquals(status.ordinal(), reader.u16());
        if (status != Status.SUCCESS) assertFalse(reader.string(1024).isBlank());
    }

    @Test void fragmentedAndCoalescedFramesAreProcessedInWireOrder() throws Exception {
        try (var broker = BrokerServer.start(config(4, 3000, 2500)); var socket = raw(broker)) {
            byte[] create = encode(CREATE, 77, new Writer().string("ordered").i32(1));
            var out = socket.getOutputStream();
            for (int i = 0; i < 5; i++) { out.write(create[i]); out.flush(); }
            var rest = new java.io.ByteArrayOutputStream();
            rest.write(create, 5, create.length - 5);
            rest.write(encode(PRODUCE, 81, new Writer().string("ordered").i32(0).blobPair(null, new byte[]{7})));
            rest.write(encode(FETCH, 3, new Writer().string("ordered").i32(0).i64(0).i32(2).i32(100)));
            out.write(rest.toByteArray());
            expect(socket, CREATE, 77, Status.SUCCESS);
            expect(socket, PRODUCE, 81, Status.SUCCESS);
            expect(socket, FETCH, 3, Status.SUCCESS);
        }
    }

    @Test void rejectsUnknownOpcodeVersionFlagsInvalidUtf8AndTrailingPayloadThenAcceptsPing() throws Exception {
        try (var broker = BrokerServer.start(config(4, 3000, 2500)); var s = raw(broker)) {
            var out = s.getOutputStream();
            out.write(encode(88, 1, new Writer()));
            expect(s, 88, 1, Status.UNKNOWN_OPERATION);
            out.write(Wire.encodeVersion(new Frame(PING, 2, new byte[0]), MAX, 2, 0));
            expect(s, PING, 2, Status.UNSUPPORTED_VERSION);
            out.write(Wire.encodeVersion(new Frame(PING, 7, new byte[0]), MAX, 1, 9));
            expect(s, PING, 7, Status.INVALID_REQUEST);
            out.write(encode(PING, 3, new Writer().u16(42)));
            expect(s, PING, 3, Status.INVALID_REQUEST);
            out.write(encode(PRODUCE, 4, new Writer().string("test").i32(0).i32(-2).i32(0)));
            expect(s, PRODUCE, 4, Status.INVALID_REQUEST);
            out.write(encode(PRODUCE, 5, new Writer().string("test").i32(0).i32(1).i32(3)));
            expect(s, PRODUCE, 5, Status.INVALID_REQUEST);
            out.write(encode(DESCRIBE, 6, new Writer().u16(1).bytes(new byte[]{(byte) 255})));
            expect(s, DESCRIBE, 6, Status.INVALID_REQUEST);
            out.write(encode(PING, 8, new Writer()));
            expect(s, PING, 8, Status.SUCCESS);
        }
    }

    @Test void badCrcClosesOnlyTheSendingConnection() throws Exception {
        try (var broker = BrokerServer.start(config(4, 3000, 2500)); var s = raw(broker)) {
            byte[] packet = encode(PING, 31, new Writer());
            packet[packet.length - 1] ^= 1;
            s.getOutputStream().write(packet);
            expect(s, PING, 31, Status.CORRUPT_FRAME);
            assertEquals(-1, s.getInputStream().read());
            try (var healthy = new BrokerClient("127.0.0.1", broker.port())) { healthy.ping(); }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 19, 65537})
    void impossibleLengthClosesBeforeBodyArrives(int size) throws Exception {
        try (var broker = BrokerServer.start(config(4, 3000, 2500)); var s = raw(broker)) {
            s.getOutputStream().write(ByteBuffer.allocate(4).putInt(size).array());
            assertEquals(-1, s.getInputStream().read());
        }
    }

    @Test void partialFrameDeadlineAndIdleTimeoutReleaseConnections() throws Exception {
        try (var broker = BrokerServer.start(config(4, 700, 250)); var partial = raw(broker); var idle = raw(broker)) {
            partial.getOutputStream().write(0);
            assertEquals(-1, partial.getInputStream().read());
            assertEquals(-1, idle.getInputStream().read());
            until(() -> broker.activeConnections() == 0);
        }
    }

    @Test void disconnectedPartialRequestDoesNotCreateTopicAndReleasesTheConnectionSlot() throws Exception {
        try (var broker = BrokerServer.start(config(1, 5000, 4000))) {
            try (var first = raw(broker)) {
                first.getOutputStream().write(encode(CREATE, 4, new Writer().string("partial").i32(1)), 0, 17);
                until(() -> broker.activeConnections() == 1);
                try (var second = raw(broker)) { assertEquals(-1, second.getInputStream().read()); }
            }
            until(() -> broker.activeConnections() == 0);
            try (var c = new BrokerClient("127.0.0.1", broker.port())) {
                c.ping();
                assertTrue(c.listTopics().isEmpty());
            }
        }
    }

    @Test void boundedWorkerQueueRejectsAndRecovers() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var broker = new BrokerServer(config(5, 12_000, 10_000), frame -> {
            if (frame.id() == 11) { entered.countDown(); await(release); }
            return frame;
        }); var a = raw(broker); var b = raw(broker); var c = raw(broker)) {
            try {
                a.getOutputStream().write(encode(PING, 11, new Writer()));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                b.getOutputStream().write(encode(PING, 22, new Writer()));
                until(() -> broker.queuedRequests() == 1);
                c.getOutputStream().write(encode(PING, 33, new Writer()));
                expect(c, PING, 33, Status.OVERLOADED);
            } finally { release.countDown(); }
            expect(a, PING, 11, Status.SUCCESS);
            expect(b, PING, 22, Status.SUCCESS);
            c.getOutputStream().write(encode(PING, 44, new Writer()));
            expect(c, PING, 44, Status.SUCCESS);
        }
    }

    @Test void ackLostAfterAppendStillLeavesOneRecordAndShutdownDrainsWork() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var cfg = config(4, 12_000, 10_000);
        var broker = new BrokerServer(cfg, frame -> {
            if (frame.id() == 81) { entered.countDown(); await(release); }
            return frame;
        });
        var executor = Executors.newSingleThreadExecutor();
        try {
            try (var admin = new BrokerClient("127.0.0.1", broker.port()); var producer = raw(broker)) {
                admin.createTopic("events", 1);
                producer.getOutputStream().write(encode(PRODUCE, 81,
                        new Writer().string("events").i32(0).blobPair(null, new byte[]{23})));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
            }
            var stop = executor.submit(() -> { broker.close(); return null; });
            until(() -> broker.state() == BrokerServer.State.STOPPING);
            assertFalse(stop.isDone());
            release.countDown();
            stop.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            executor.shutdownNow();
            broker.close();
        }
        try (var reopened = BrokerServer.start(cfg); var client = new BrokerClient("127.0.0.1", reopened.port())) {
            var result = client.fetch("events", 0, 0, 5, 100);
            assertEquals(1, result.highWatermark());
            assertArrayEquals(new byte[]{23}, result.records().getFirst().value());
        }
    }

    @Test void workerDeadlineDoesNotInterruptAnAlreadyAcceptedOperation() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var broker = new BrokerServer(config(4, 3000, 400), frame -> {
            if (frame.id() == 20) { entered.countDown(); await(release); }
            return frame;
        }); var socket = raw(broker)) {
            try {
                socket.getOutputStream().write(encode(PING, 20, new Writer()));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertEquals(-1, socket.getInputStream().read());
            } finally { release.countDown(); }
            try (var c = new BrokerClient("127.0.0.1", broker.port())) { c.ping(); }
        }
    }

    @Test void separateProcessAcknowledgmentsSurviveHardStop() throws Exception {
        String java = ProcessHandle.current().info().command().orElseThrow();
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Path stdout = directory.resolve("process.txt");
        var process = new ProcessBuilder(java, "-cp", cp, "io.astrastream.broker.cli.Main", "server",
                "--port", "0", "--data", directory.toString()).redirectErrorStream(true)
                .redirectOutput(stdout.toFile()).start();
        try {
            until(() -> !process.isAlive() || readText(stdout).contains("AstraStream listening on"));
            String line = Files.readAllLines(stdout).stream().filter(s -> s.contains("AstraStream listening on")).findFirst().orElseThrow();
            int port = Integer.parseInt(line.substring(line.lastIndexOf(':') + 1));
            try (var c = new BrokerClient("127.0.0.1", port)) {
                c.createTopic("crash", 1);
                for (int i = 0; i < 20; i++) assertEquals(i, c.produce("crash", 0, null, new byte[]{(byte) i}).offset());
            }
        } finally {
            if (process.isAlive()) process.destroyForcibly();
            assertTrue(process.waitFor(10, TimeUnit.SECONDS));
        }
        try (var broker = BrokerServer.start(config(4, 5000, 3000));
             var c = new BrokerClient("127.0.0.1", broker.port())) {
            var batch = c.fetch("crash", 0, 0, 20, 1024);
            assertEquals(20, batch.highWatermark());
            for (int i = 0; i < 20; i++) assertArrayEquals(new byte[]{(byte) i}, batch.records().get(i).value());
        }
    }

    private static String readText(Path path) {
        try { return Files.readString(path); } catch (IOException ex) { return ""; }
    }
    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(12, TimeUnit.SECONDS)) throw new IllegalStateException("Wait exceeded test deadline");
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); throw new IllegalStateException(ex); }
    }
    private static void until(BooleanSupplier expression) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
        while (!expression.getAsBoolean() && System.nanoTime() < end) Thread.sleep(10);
        assertTrue(expression.getAsBoolean(), "condition did not become true");
    }
}
