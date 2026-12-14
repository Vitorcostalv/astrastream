package io.astrastream.cluster;

import io.astrastream.broker.client.BrokerClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ProcessRecoveryTest {
    @TempDir Path dir;
    private record Child(Process process, StringBuffer transcript, StringBuffer stderr,
                         Thread reader, Thread errorReader, Path data, int peer) { }

    @Test void threeJvmProcessesRecoverWriteWithNoAckAfterLeaderIsKilled() throws Exception {
        var addresses = ClusterIntegrationTest.addresses();
        String peers = String.join(",", addresses.entrySet().stream()
                .map(e -> e.getKey() + "=127.0.0.1:" + e.getValue().getPort()).toList());
        Map<Integer, Child> nodes = new HashMap<>();
        Map<Integer, Integer> ports = new HashMap<>();
        try (var workers = Executors.newSingleThreadExecutor()) {
            try {
                for (int i = 1; i <= 3; i++) {
                    nodes.put(i, start(i, peers));
                    ports.put(i, awaitPort(nodes.get(i)));
                }
                int leader = leader(ports);
                try (var client = new BrokerClient("127.0.0.1", ports.get(leader))) {
                    assertEquals(0, client.produce("events", 0, null, new byte[]{1}).offset());
                }
                var port = ports.get(leader);
                var notConfirmedToClient = workers.submit(() -> {
                    try (var client = new BrokerClient("127.0.0.1", port, 2000, 12000, 8 << 20)) {
                        return assertThrows(IOException.class, () -> client.produce("events", 0, null, new byte[]{2}));
                    }
                });
                ClusterIntegrationTest.until(() -> nodes.get(leader).transcript().toString().contains("QUORUM_AND_APPLICATION 1"));
                stop(nodes.remove(leader));
                ports.remove(leader);
                assertNotNull(notConfirmedToClient.get(8, TimeUnit.SECONDS));

                int successor = leader(ports);
                try (var c = new BrokerClient("127.0.0.1", ports.get(successor))) {
                    var existing = c.fetch("events", 0, 0, 10, 2000);
                    assertEquals(2, existing.highWatermark());
                    assertArrayEquals(new byte[]{2}, existing.records().get(1).value());
                    assertEquals(2, c.produce("events", 0, null, new byte[]{3}).offset());
                }
                nodes.put(leader, start(leader, peers));
                ports.put(leader, awaitPort(nodes.get(leader)));
                var local = new ClusterClient("127.0.0.1", ports.get(leader));
                ClusterIntegrationTest.until(() -> {
                    try { return local.fetchLocal("events", 0, 0, 10, 2000).highWatermark() == 3; }
                    catch (IOException ex) { return false; }
                });
                var finalBatch = local.fetchLocal("events", 0, 0, 10, 2000);
                for (int i = 0; i < 3; i++) {
                    assertEquals(i, finalBatch.records().get(i).offset());
                    assertArrayEquals(new byte[]{(byte) (i + 1)}, finalBatch.records().get(i).value());
                }
                System.out.println("process quorum -> forced kill before reply -> successor -> replica recovery; offsets 0,1,2");
            } finally {
                for (Child node : nodes.values()) stop(node);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"LOCAL_DURABLE", "QUORUM_BEFORE_COMMIT", "COMMIT_DURABLE",
            "PROJECTION_DURABLE", "AFTER_ACK"})
    void restartAtDurabilityBoundaries(String stage) throws Exception {
        var addresses = ClusterIntegrationTest.addresses();
        String peers = String.join(",", addresses.entrySet().stream()
                .map(e -> e.getKey() + "=127.0.0.1:" + e.getValue().getPort()).toList());
        Map<Integer, Child> nodes = new HashMap<>();
        Map<Integer, Integer> ports = new HashMap<>();
        try (var worker = Executors.newSingleThreadExecutor()) {
            try {
                for (int i = 1; i <= 3; i++) {
                    nodes.put(i, start(i, peers, -1, stage, 1));
                    ports.put(i, awaitPort(nodes.get(i)));
                }
                int original = leader(ports);
                int port = ports.get(original);
                try (var client = new BrokerClient("127.0.0.1", port)) {
                    assertEquals(0, client.produce("events", 0, null, new byte[]{11}).offset());
                }
                var client = new ClusterClient("127.0.0.1", port);
                var status = client.status("events", 0);
                long index = status.lastIndex() + 1;
                var root = dir.resolve("data-" + original);
                java.nio.file.Files.writeString(root.resolve("test-crash-arm"), Long.toString(index));
                var write = worker.submit(() -> {
                    try (var c = new BrokerClient("127.0.0.1", port, 2000, 12000, 8 << 20)) {
                        if (stage.equals("AFTER_ACK")) return c.produce("events", 0, null, new byte[]{22}).offset();
                        assertThrows(IOException.class, () -> c.produce("events", 0, null, new byte[]{22}));
                        return -1L;
                    }
                });
                if (stage.equals("AFTER_ACK")) assertEquals(1L, write.get(8, TimeUnit.SECONDS));
                else ClusterIntegrationTest.until(() -> nodes.get(original).transcript().toString()
                        .contains("CHECKPOINT " + stage + " " + index));
                stop(nodes.remove(original));
                ports.remove(original);
                java.nio.file.Files.delete(root.resolve("test-crash-arm"));
                var groupDir = root.resolve("group-0");
                boolean durableCommit = !stage.equals("LOCAL_DURABLE") && !stage.equals("QUORUM_BEFORE_COMMIT");
                try (var disk = new RaftDisk(groupDir)) {
                    assertEquals(index, disk.size());
                    assertEquals(durableCommit ? index : index - 1, disk.state().commit());
                }
                try (var recovered = new RaftGroup(original, ClusterIntegrationTest.TIMING, groupDir)) {
                    assertEquals(durableCommit ? index : index - 1, recovered.metrics().applied());
                    var batch = recovered.fetch(false, 0, 10, 512);
                    assertEquals(durableCommit ? 2 : 1, batch.highWatermark());
                    assertArrayEquals(new byte[]{11}, batch.records().getFirst().value());
                    if (durableCommit) assertArrayEquals(new byte[]{22}, batch.records().get(1).value());
                }
                if (!stage.equals("AFTER_ACK")) assertEquals(-1L, write.get(8, TimeUnit.SECONDS));
                int successor = leader(ports);
                int count = stage.equals("LOCAL_DURABLE") ? 1 : 2;
                try (var c = new BrokerClient("127.0.0.1", ports.get(successor))) {
                    var batch = c.fetch("events", 0, 0, 10, 512);
                    assertEquals(count, batch.highWatermark());
                    for (int i = 0; i < count; i++) {
                        assertEquals(i, batch.records().get(i).offset());
                        assertArrayEquals(new byte[]{(byte) (11 * (i + 1))}, batch.records().get(i).value());
                    }
                    assertEquals(count, c.produce("events", 0, null, new byte[]{33}).offset());
                }
                nodes.put(original, start(original, peers, -1, "", 1));
                int restarted = awaitPort(nodes.get(original));
                var local = new ClusterClient("127.0.0.1", restarted);
                ClusterIntegrationTest.until(() -> {
                    try { return local.fetchLocal("events", 0, 0, 10, 512).highWatermark() == count + 1; }
                    catch (IOException ex) { return false; }
                });
                var batch = local.fetchLocal("events", 0, 0, 10, 512);
                assertEquals(count, batch.records().getLast().offset());
                assertArrayEquals(new byte[]{33}, batch.records().getLast().value());
                var done = local.status("events", 0);
                assertTrue(done.commit() >= index);
                assertEquals(done.commit(), done.applied());
                System.out.println("Hard kill: " + stage + "; recovered without duplicate offsets");
            } finally {
                for (Child node : nodes.values()) stop(node);
            }
        }
    }

    @Test void minorityAndFollowerIsolationAcrossThreeProcesses() throws Exception {
        var addresses = ClusterIntegrationTest.addresses();
        String peers = String.join(",", addresses.entrySet().stream()
                .map(e -> e.getKey() + "=127.0.0.1:" + e.getValue().getPort()).toList());
        Map<Integer, Child> nodes = new HashMap<>();
        Map<Integer, Integer> ports = new HashMap<>();
        try {
            for (int i = 1; i <= 3; i++) {
                nodes.put(i, start(i, peers, -1, "PARTITION_GATE", 1));
                ports.put(i, awaitPort(nodes.get(i)));
            }
            int primary = leader(ports);
            int follower = primary % 3 + 1;
            int primaryPort = ports.get(primary);
            writeByte(primaryPort, 0, 1);
            for (int port : ports.values()) awaitLocalWatermark(port, 1);
            Path cutFollower = dir.resolve("test-isolate-" + follower);
            java.nio.file.Files.createFile(cutFollower);
            writeByte(primaryPort, 1, 2);
            var local = new ClusterClient("127.0.0.1", ports.get(follower));
            assertEquals(1, local.fetchLocal("events", 0, 0, 10, 512).highWatermark());
            java.nio.file.Files.delete(cutFollower);
            awaitLocalWatermark(ports.get(follower), 2);
            int isolated = leader(ports);
            int isolatedPort = ports.get(isolated);
            Path cutLeader = dir.resolve("test-isolate-" + isolated);
            java.nio.file.Files.createFile(cutLeader);
            var majority = new HashMap<>(ports);
            majority.remove(isolated);
            int successor = leader(majority);
            assertNotEquals(isolated, successor);
            writeByte(ports.get(successor), 2, 3);
            try (var blocked = new BrokerClient("127.0.0.1", isolatedPort)) {
                var err = assertThrows(io.astrastream.broker.protocol.BrokerException.class,
                        () -> blocked.produce("events", 0, null, new byte[]{99}));
                assertEquals(io.astrastream.broker.protocol.Status.QUORUM_UNAVAILABLE, err.status());
            }
            assertEquals(2, new ClusterClient("127.0.0.1", isolatedPort)
                    .fetchLocal("events", 0, 0, 10, 512).highWatermark());
            java.nio.file.Files.delete(cutLeader);
            for (int port : ports.values()) {
                awaitLocalWatermark(port, 3);
                var batch = new ClusterClient("127.0.0.1", port).fetchLocal("events", 0, 0, 10, 512);
                for (int i = 0; i < 3; i++) {
                    assertEquals(i, batch.records().get(i).offset());
                    assertArrayEquals(new byte[]{(byte) (i + 1)}, batch.records().get(i).value());
                }
            }
        } finally {
            for (Child node : nodes.values()) stop(node);
        }
    }

    private static void writeByte(int port, long expected, int value) throws IOException {
        try (var client = new BrokerClient("127.0.0.1", port)) {
            assertEquals(expected, client.produce("events", 0, null, new byte[]{(byte) value}).offset());
        }
    }

    private static void awaitLocalWatermark(int port, long count) throws Exception {
        var local = new ClusterClient("127.0.0.1", port);
        ClusterIntegrationTest.until(() -> {
            try { return local.fetchLocal("events", 0, 0, 1, 128).highWatermark() == count; }
            catch (IOException ex) { return false; }
        });
    }

    @ParameterizedTest(name = "same partition reply waits during {0}")
    @ValueSource(strings = {"MONITOR", "LOCAL_DURABLE", "COMMIT_DURABLE", "PROJECTION_DURABLE", "REPLY"})
    void authenticatedReplyStaysInFlightWhileSamePartitionMonitorIsHeld(String checkpoint) throws Exception {
        var addresses = ClusterIntegrationTest.addresses();
        String peers = String.join(",", addresses.entrySet().stream()
                .map(e -> e.getKey() + "=127.0.0.1:" + e.getValue().getPort()).toList());
        Map<Integer, Child> nodes = new HashMap<>();
        Map<Integer, Integer> ports = new HashMap<>();
        Path gate = null;
        try (var clients = Executors.newFixedThreadPool(8)) {
            try {
                for (int i = 1; i <= 3; i++) {
                    nodes.put(i, start(i, peers, -1, "TRACE_CONTROL", 2));
                    ports.put(i, awaitPort(nodes.get(i)));
                }
                int first = leader(ports, 0), second = leader(ports, 1);
                gate = nodes.get(first).data();
                long seed = produce(ports.get(first), 0, 45);
                assertEquals(0, seed);
                signal(gate, "pause.response");
                var arrived = record(awaitSignal(gate, "response.paused"));
                assertEquals("HEARTBEAT", arrived[9]);
                assertEquals("TCP_RESPONSE_RECEIVED", arrived[12]);
                signal(gate, "hold." + checkpoint);
                java.util.concurrent.Future<Long> append = null;
                if (!checkpoint.equals("MONITOR") && !checkpoint.equals("REPLY")) {
                    int port = ports.get(first);
                    append = clients.submit(() -> produce(port, 0, 46));
                }
                awaitSignal(gate, "monitor.held");
                signal(gate, "release.response");
                String owners = awaitSignal(gate, "monitor.owner");
                assertTrue(owners.contains("owner="));
                assertTrue(owners.contains("RaftGroup"));
                assertTrue(owners.contains("waiter-stack="));
                assertTrue(owners.contains("inFlight=true"));
                int other = ports.get(second);
                var independent = clients.submit(() -> produce(other, 1, 70));
                assertEquals(0L, independent.get(5, TimeUnit.SECONDS));
                signal(gate, "release.monitor");
                if (append != null) assertEquals(1L, append.get(6, TimeUnit.SECONDS));
                int successor = leader(ports, 0);
                int offset = append == null ? 1 : 2;
                assertEquals(offset, produce(ports.get(successor), 0, 49));
                for (int port : ports.values()) {
                    var local = new ClusterClient("127.0.0.1", port);
                    for (int p = 0; p < 2; p++) {
                        final int part = p, size = part == 0 ? offset + 1 : 1;
                        ClusterIntegrationTest.until(() -> {
                            try { return local.fetchLocal("events", part, 0, 10, 512).highWatermark() == size; }
                            catch (IOException ex) { return false; }
                        });
                        var got = local.fetchLocal("events", part, 0, 10, 512).records();
                        for (int j = 0; j < size; j++) {
                            assertEquals(j, got.get(j).offset());
                            int value = part == 1 ? 70 : j == 0 ? 45 : j == offset ? 49 : 46;
                            assertArrayEquals(new byte[]{(byte) value}, got.get(j).value());
                        }
                    }
                }
                var trace = traceSnapshot(gate);
                String seq = arrived[6];
                String[] start = point(trace, seq, "REPLY_LOCK_WAIT_STARTED");
                String[] acquired = point(trace, seq, "REPLY_LOCK_ACQUIRED");
                String[] completed = point(trace, seq, "REPLY_COMPLETED");
                String[] freed = point(trace, seq, "INFLIGHT_RELEASED");
                long startNs = stamp(start), endNs = stamp(acquired);
                assertTrue(stamp(arrived) < startNs && startNs < endNs &&
                        endNs <= stamp(completed) && stamp(completed) <= stamp(freed));
                var sends = trace.stream().filter(e -> e[3].equals("0") && e[5].equals(arrived[5])
                        && e[12].equals("TCP_REQUEST_SENT")).toList();
                assertTrue(sends.stream().noneMatch(e -> stamp(e) > stamp(arrived) && stamp(e) < stamp(freed)));
                var sent = point(trace, seq, "TCP_REQUEST_SENT");
                var next = sends.stream().filter(e -> stamp(e) >= stamp(freed)).findFirst().orElseThrow();
                var recipient = traceSnapshot(nodes.get(Integer.parseInt(arrived[5])).data());
                var accepted = recipient.stream().filter(e -> e[3].equals("0") && e[5].equals(sent[2])
                        && e[12].equals("RECEIVE_ACCEPTED") && e[14].equals(sent[14])
                        && e[7].equals(sent[7]) && e[10].equals(sent[10]) && e[11].equals(sent[11]))
                        .findFirst().orElseThrow();
                System.out.printf(java.util.Locale.ROOT,
                        "causal-trace checkpoint=%s route=%s/%s->%s seq=%s term=%s source=%s waitMs=%.3f sendGapMs=%.3f%n",
                        checkpoint, sent[2], sent[3], sent[5], seq, sent[7], sent[14],
                        (endNs - startNs) / 1e6, (stamp(next) - stamp(sent)) / 1e6);
                for (var row : java.util.List.of(sent, accepted, arrived, start, acquired, completed, freed, next))
                    System.out.println("trace " + String.join("\t", row));
                System.out.println(owners);
            } finally {
                // Always release before executor close and before terminating children.
                if (gate != null) {
                    signal(gate, "release.response");
                    signal(gate, "release.monitor");
                }
                for (Child child : nodes.values()) stop(child);
            }
        }
    }

    private static long produce(int port, int part, int value) throws IOException {
        try (var client = new BrokerClient("127.0.0.1", port)) {
            return client.produce("events", part, null, new byte[]{(byte) value}).offset();
        }
    }

    private static void signal(Path dir, String label) throws IOException {
        java.nio.file.Files.writeString(dir.resolve(label), "1");
    }

    private static String awaitSignal(Path dir, String label) throws Exception {
        Path path = dir.resolve(label);
        ClusterIntegrationTest.until(() -> {
            try { return java.nio.file.Files.isRegularFile(path) && java.nio.file.Files.size(path) > 0; }
            catch (IOException ex) { return false; }
        });
        return java.nio.file.Files.readString(path);
    }

    private static String[] record(String line) { return line.split("\t", -1); }
    private static long stamp(String[] row) { return Long.parseLong(row[1]); }
    private static String[] point(java.util.List<String[]> trace, String seq, String stage) {
        return trace.stream().filter(e -> e[6].equals(seq) && e[12].equals(stage)).findFirst().orElseThrow();
    }

    private static java.util.List<String[]> traceSnapshot(Path dir) throws Exception {
        java.nio.file.Files.deleteIfExists(dir.resolve("trace.done"));
        signal(dir, "trace.request");
        awaitSignal(dir, "trace.done");
        return java.nio.file.Files.readAllLines(dir.resolve("heartbeat.tsv")).stream()
                .map(ProcessRecoveryTest::record).toList();
    }

    static java.util.stream.IntStream completeRuns() {
        return java.util.stream.IntStream.rangeClosed(1, System.getProperty("os.name").startsWith("Windows") ? 5 : 1);
    }

    @ParameterizedTest(name = "10k durable run {0}")
    @MethodSource("completeRuns")
    void tenThousandEventsAcrossTwoPartitionsAndLeaderRestart(int attempt) throws Exception {
        System.out.printf("full-load run=%d java=%s os=%s fs=%s cpus=%d threads=rx4/tx8/tick2 "
                        + "tickMs=35 electionMs=1500..3000 peerTimeoutMs=1000%n",
                attempt, System.getProperty("java.runtime.version"), System.getProperty("os.name"),
                java.nio.file.Files.getFileStore(dir).type(), Runtime.getRuntime().availableProcessors());
        var addresses = ClusterIntegrationTest.addresses();
        String peers = String.join(",", addresses.entrySet().stream()
                .map(e -> e.getKey() + "=127.0.0.1:" + e.getValue().getPort()).toList());
        Map<Integer, Child> nodes = new HashMap<>();
        Map<Integer, Integer> ports = new HashMap<>();
        var expected = new java.util.concurrent.ConcurrentHashMap<Long, Integer>();
        var samples = new long[10000];
        var errors = new AtomicInteger();
        var timeouts = new AtomicInteger();
        long started = System.nanoTime();
        try (var workers = Executors.newFixedThreadPool(8)) {
            try {
                for (int i = 1; i <= 3; i++) {
                    nodes.put(i, start(i, peers, -1, "", 2));
                    ports.put(i, awaitPort(nodes.get(i)));
                }
                int first = leader(ports, 0);
                int second = leader(ports, 1);
                round(workers, new int[]{ports.get(first), ports.get(second)}, 0, 5000, 8, expected, samples, errors, timeouts, ports, nodes);
                verifyPartition(new ClusterClient("127.0.0.1", ports.get(first)), ports.get(first), 0, 2500, expected, true);
                collectDiagnostics(Map.of(first, nodes.get(first)), ports, "before planned stop");
                long failedAt = System.nanoTime();
                stop(nodes.remove(first));
                ports.remove(first);
                int successor = leader(ports, 0);
                assertNotEquals(first, successor);
                try (var c = new BrokerClient("127.0.0.1", ports.get(successor))) {
                    assertEquals(2500, c.fetch("events", 0, 0, 1, 64).highWatermark());
                }
                long recovered = System.nanoTime() - failedAt;
                int other = leader(ports, 1);
                round(workers, new int[]{ports.get(successor), ports.get(other)}, 5000, 5000, 8, expected, samples, errors, timeouts, ports, nodes);
                verifyPartition(null, ports.get(successor), 0, 5000, expected, true);
                verifyPartition(null, ports.get(other), 1, 5000, expected, true);

                nodes.put(first, start(first, peers, -1, "", 2));
                ports.put(first, awaitPort(nodes.get(first)));
                for (int port : ports.values()) {
                    var local = new ClusterClient("127.0.0.1", port);
                    for (int partition = 0; partition < 2; partition++) {
                        final int p = partition;
                        awaitLoadReplica(local, p);
                        verifyPartition(local, port, p, 5000, expected, false);
                    }
                }
                collectDiagnostics(nodes, ports, "after convergence");
                assertEquals(10000, expected.size());
                assertEquals(0, errors.get());
                assertEquals(0, timeouts.get());
                java.util.Arrays.sort(samples);
                double average = java.util.Arrays.stream(samples).average().orElseThrow() / 1e6;
                System.out.printf(java.util.Locale.ROOT,
                        "load attempts=10000 run=%d acks=%d consumedLogical=10000 replicaRecordsRead=30000 meanMs=%.3f p95Ms=%.3f "
                                + "p99Ms=%.3f errors=%d timeouts=%d recoveryMs=%.3f totalMs=%.3f%n",
                        attempt, expected.size(), average, samples[9499] / 1e6, samples[9899] / 1e6,
                        errors.get(), timeouts.get(), recovered / 1e6, (System.nanoTime() - started) / 1e6);
            } finally {
                for (Child node : nodes.values()) stop(node);
            }
        }
    }

    @ParameterizedTest(name = "128 event diagnostic, {0} clients")
    @ValueSource(ints = {1, 2, 4, 8})
    void measureSmallLoadAtEachConcurrency(int clients) throws Exception {
        var addresses = ClusterIntegrationTest.addresses();
        String peers = String.join(",", addresses.entrySet().stream()
                .map(e -> e.getKey() + "=127.0.0.1:" + e.getValue().getPort()).toList());
        Map<Integer, Child> nodes = new HashMap<>();
        Map<Integer, Integer> ports = new HashMap<>();
        var expected = new java.util.concurrent.ConcurrentHashMap<Long, Integer>();
        var errors = new AtomicInteger();
        var timeouts = new AtomicInteger();
        var samples = new long[128];
        try (var workers = Executors.newFixedThreadPool(clients)) {
            try {
                for (int i = 1; i <= 3; i++) {
                    nodes.put(i, start(i, peers, -1, "", 2));
                    ports.put(i, awaitPort(nodes.get(i)));
                }
                var leaders = new int[]{ports.get(leader(ports, 0)), ports.get(leader(ports, 1))};
                round(workers, leaders, 0, 128, clients, expected, samples, errors, timeouts, ports, nodes);
                int used = clients == 1 ? 1 : 2;
                for (int p = 0; p < used; p++)
                    verifyPartition(null, leaders[p], p, 128 / used, expected, true);
                assertEquals(128, expected.size());
                java.util.Arrays.sort(samples);
                System.out.printf(java.util.Locale.ROOT,
                        "small-load clients=%d acks=%d meanMs=%.3f p95Ms=%.3f maxMs=%.3f errors=%d timeouts=%d%n",
                        clients, expected.size(), java.util.Arrays.stream(samples).average().orElseThrow() / 1e6,
                        samples[121] / 1e6, samples[127] / 1e6, errors.get(), timeouts.get());
                collectDiagnostics(nodes, ports, "small load clients=" + clients);
            } finally {
                for (Child node : nodes.values()) stop(node);
            }
        }
    }

    private static void awaitLoadReplica(ClusterClient local, int partition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(4);
        while (System.nanoTime() < deadline) {
            try {
                if (local.fetchLocal("events", partition, 0, 1, 64).highWatermark() == 5000) return;
            } catch (IOException ex) { /* peer is starting or recovering */ }
            Thread.sleep(100);
        }
        fail("Replica did not reach 5000 records in partition " + partition);
    }

    private static void round(java.util.concurrent.ExecutorService workers, int[] ports, int first, int count, int clients,
                              Map<Long, Integer> expected, long[] samples, AtomicInteger errors,
                              AtomicInteger timeouts, Map<Integer, Integer> allPorts,
                              Map<Integer, Child> nodes) throws Exception {
        var snapshotTaken = new java.util.concurrent.atomic.AtomicBoolean();
        var snapshotFinished = new java.util.concurrent.CountDownLatch(1);
        var ready = new java.util.concurrent.CountDownLatch(clients);
        var tasks = new java.util.ArrayList<java.util.concurrent.Future<Void>>();
        for (int worker = 0; worker < clients; worker++) {
            int lane = worker;
            tasks.add(workers.submit(() -> {
                int partition = lane % 2;
                try (var client = new BrokerClient("127.0.0.1", ports[partition], 3000, 10000, 8 << 20)) {
                    ready.countDown();
                    assertTrue(ready.await(10, TimeUnit.SECONDS));
                    for (int i = first + lane; i < first + count; i += clients) {
                        var value = java.nio.ByteBuffer.allocate(4).putInt(i).array();
                        long start = System.nanoTime();
                        long offset = client.produce("events", partition, null, value).offset();
                        samples[i] = System.nanoTime() - start;
                        assertNull(expected.putIfAbsent(((long) partition << 32) | offset, i));
                    }
                } catch (java.net.SocketTimeoutException ex) {
                    timeouts.incrementAndGet();
                    if (snapshotTaken.compareAndSet(false, true)) {
                        try { logLoadFailure(first, lane, expected, allPorts, nodes, ex); }
                        finally { snapshotFinished.countDown(); }
                    }
                    throw ex;
                } catch (IOException ex) {
                    errors.incrementAndGet();
                    if (snapshotTaken.compareAndSet(false, true)) {
                        try { logLoadFailure(first, lane, expected, allPorts, nodes, ex); }
                        finally { snapshotFinished.countDown(); }
                    }
                    throw ex;
                }
                return null;
            }));
        }
        // A correctness deadline, not a throughput requirement; every write still forces durable storage.
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(8);
        try {
            for (var task : tasks) task.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (java.util.concurrent.TimeoutException ex) {
            if (snapshotTaken.compareAndSet(false, true)) {
                try { logLoadFailure(first, -1, expected, allPorts, nodes, ex); }
                finally { snapshotFinished.countDown(); }
            }
            throw ex;
        } finally {
            // Another lane can fail first in submission order. Let the diagnostic lane finish
            // before the caller's cleanup forcibly kills the very nodes it needs to query.
            try {
                if (snapshotTaken.get() && !snapshotFinished.await(30, TimeUnit.SECONDS))
                    System.err.println("Timed out collecting live cluster state before cleanup");
            } finally {
                for (var task : tasks) if (!task.isDone()) task.cancel(true);
            }
        }
    }

    private static void logLoadFailure(int wave, int lane, Map<Long, Integer> expected,
                                       Map<Integer, Integer> ports, Map<Integer, Child> nodes, Exception ex) {
        System.err.printf("load failure waveStart=%d lane=%d acks=%d error=%s%n", wave, lane, expected.size(), ex);
        reportProcesses(nodes, ports, "first load failure");
        for (var child : nodes.values()) {
            if (!child.process().isAlive()) continue;
            try { signal(child.data(), "trace.request"); }
            catch (IOException e) { System.err.println("trace request unavailable: " + e); }
        }
        for (int partition = 0; partition < 2; partition++) {
            final int p = partition;
            long maxAck = expected.keySet().stream().filter(k -> (k >>> 32) == p)
                    .mapToLong(k -> k & 0xffffffffL).max().orElse(-1);
            System.err.printf("partition=%d lastAck=%d%n", p, maxAck);
            for (var e : ports.entrySet()) {
                if (!nodes.get(e.getKey()).process().isAlive()) continue;
                try {
                    var status = new ClusterClient("127.0.0.1", e.getValue()).status("events", p);
                    System.err.printf("node=%d partition=%d %s%n", e.getKey(), p, status);
                } catch (IOException io) {
                    System.err.printf("node=%d partition=%d status unavailable: %s%n", e.getKey(), p, io);
                }
            }
        }
        collectDiagnostics(nodes, ports, "failure-time sample");
        for (var node : nodes.entrySet()) {
            try {
                var data = node.getValue().data();
                if (java.nio.file.Files.exists(data.resolve("trace.done"))) {
                    var root = Path.of("target/surefire-reports");
                    java.nio.file.Files.createDirectories(root);
                    var destination = root.resolve("heartbeat-" + data.getParent().getFileName() + "-" + node.getValue().process().pid() + ".tsv");
                    java.nio.file.Files.copy(data.resolve("heartbeat.tsv"), destination,
                            java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                    System.err.println("correlated heartbeat trace: " + destination);
                    summarizeTrace(java.nio.file.Files.readAllLines(destination).stream()
                            .map(ProcessRecoveryTest::record).toList());
                }
            } catch (IOException e) { System.err.println("trace capture unavailable: " + e); }
            var tail = node.getValue().transcript().toString().lines().filter(line -> !line.startsWith("READY ")).toList();
            System.err.printf("node=%d child output: %s%n", node.getKey(),
                    String.join(System.lineSeparator(), tail.subList(Math.max(0, tail.size() - 60), tail.size())));
        }
    }

    private static void summarizeTrace(java.util.List<String[]> rows) {
        var starts = rows.stream().filter(r -> r[12].equals("REPLY_LOCK_ACQUIRED"))
                .sorted(java.util.Comparator.comparingLong((String[] r) -> Long.parseLong(r[13])).reversed())
                .limit(3).toList();
        long ticks = rows.stream().filter(r -> r[12].equals("TICK_STARTED")).count();
        long late = rows.stream().filter(r -> r[12].equals("TICK_STARTED") && Long.parseLong(r[13]) >= 35_000_000).count();
        long busy = rows.stream().filter(r -> r[12].equals("INFLIGHT_SKIPPED")).count();
        System.err.printf("trace tail ticks=%d lateByAtLeastOnePeriod=%d skippedPeerSlots=%d%n", ticks, late, busy);
        for (var longest : starts) {
            String id = longest[6];
            long old = rows.stream().filter(r -> r[6].equals(id) && r[12].equals("TCP_REQUEST_SENT"))
                    .mapToLong(ProcessRecoveryTest::stamp).findFirst().orElse(0);
            var sameRoute = rows.stream().filter(r -> r[3].equals(longest[3]) && r[5].equals(longest[5])).toList();
            long released = sameRoute.stream().filter(r -> r[6].equals(id) && r[12].equals("INFLIGHT_RELEASED"))
                    .mapToLong(ProcessRecoveryTest::stamp).findFirst().orElse(Long.MAX_VALUE);
            System.err.printf("correlated reply node=%s group=%s partition=%s peer=%s sequence=%s waitNs=%s%n",
                    longest[2], longest[3], longest[4], longest[5], id, longest[13]);
            for (String[] r : sameRoute) {
                if (r[6].equals(id) && !r[12].equals("INFLIGHT_SKIPPED")) System.err.println("trace " + String.join("\t", r));
            }
            if (old != 0) sameRoute.stream().filter(r -> r[12].equals("TCP_REQUEST_SENT") && stamp(r) >= released)
                    .findFirst().ifPresent(r -> System.err.printf("next route request gapNs=%d %s%n",
                            stamp(r) - old, String.join("\t", r)));
        }
    }

    private static void verifyPartition(ClusterClient local, int port, int partition, int count,
                                        Map<Long, Integer> expected, boolean consistent) throws IOException {
        try (var broker = consistent ? new BrokerClient("127.0.0.1", port) : null) {
            for (int start = 0; start < count; ) {
                var batch = consistent ? broker.fetch("events", partition, start, 256, 32768)
                        : local.fetchLocal("events", partition, start, 256, 32768);
                assertEquals(count, batch.highWatermark());
                assertFalse(batch.records().isEmpty());
                for (var record : batch.records()) {
                    assertEquals(start, record.offset());
                    assertEquals(expected.get(((long) partition << 32) | start),
                            java.nio.ByteBuffer.wrap(record.value()).getInt());
                    start++;
                }
            }
        }
    }

    private static int leader(Map<Integer, Integer> ports) throws Exception {
        return leader(ports, 0);
    }

    private static int leader(Map<Integer, Integer> ports, int partition) throws Exception {
        var selected = new AtomicInteger();
        ClusterIntegrationTest.until(() -> {
            var leaders = ports.entrySet().stream().filter(e -> {
                try {
                    var s = new ClusterClient("127.0.0.1", e.getValue()).status("events", partition);
                    return s.recentQuorum() && s.role().equals("LEADER");
                } catch (IOException ex) { return false; }
            }).map(Map.Entry::getKey).toList();
            if (leaders.size() == 1) selected.set(leaders.getFirst());
            return leaders.size() == 1;
        });
        return selected.get();
    }

    private Child start(int node, String peers) throws IOException {
        return start(node, peers, 1, "", 1);
    }

    private Child start(int node, String peers, int hit, String stage, int partitions) throws IOException {
        var javaCommand = ProcessHandle.current().info().command().orElseThrow();
        var cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var data = dir.resolve("data-" + node);
        int peer = Integer.parseInt(java.util.Arrays.stream(peers.split(",")).filter(a -> a.startsWith(node + "="))
                .findFirst().orElseThrow().split(":")[1]);
        var builder = new ProcessBuilder(javaCommand, "-cp", cp, ProcessProbe.class.getName(), Integer.toString(hit),
                stage, partitions == 2 ? "load" : "default");
        builder.environment().putAll(Map.of("ASTRA_NODE", Integer.toString(node), "ASTRA_PEERS", peers, "ASTRA_DATA",
                data.toString(), "ASTRA_PORT", "0", "ASTRA_HOST", "127.0.0.1",
                "ASTRA_PEER_BIND", "127.0.0.1", "ASTRA_TOPICS", "events:" + partitions, "ASTRA_CLUSTER_KEY", "00".repeat(32)));
        Process process = builder.start();
        StringBuffer transcript = new StringBuffer(), stderr = new StringBuffer();
        Thread reader = readPipe(process.getInputStream(), transcript, "stdout-" + node);
        Thread errorReader = readPipe(process.getErrorStream(), stderr, "stderr-" + node);
        return new Child(process, transcript, stderr, reader, errorReader, data, peer);
    }

    private static Thread readPipe(java.io.InputStream stream, StringBuffer transcript, String label) {
        return Thread.ofPlatform().daemon().name("raft-process-" + label).start(() -> {
            try (var lines = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
                for (String line; (line = lines.readLine()) != null; ) transcript.append(line).append('\n');
            } catch (IOException ex) {
                transcript.append("pipe ended: ").append(ex.getMessage()).append('\n');
            }
        });
    }

    private static void reportProcesses(Map<Integer, Child> nodes, Map<Integer, Integer> ports, String when) {
        nodes.forEach((id, child) -> {
            boolean alive = child.process().isAlive();
            System.err.printf("process checkpoint=%s node=%d pid=%d alive=%b exit=%s public=%s peer=%d stdout=%s stderr=%s%n",
                    when, id, child.process().pid(), alive,
                    child.process().isAlive() ? "running" : child.process().exitValue(),
                    ports.get(id), child.peer(), lastLine(child.transcript()), lastLine(child.stderr()));
            if (!alive) System.err.println(child.stderr());
        });
    }

    private static String lastLine(StringBuffer buffer) {
        return buffer.toString().lines().reduce((first, last) -> last).orElse("<none>");
    }

    private static void collectDiagnostics(Map<Integer, Child> nodes, Map<Integer, Integer> ports, String phase) {
        reportProcesses(nodes, ports, phase);
        var pending = new java.util.ArrayList<Child>();
        for (var node : nodes.values()) {
            if (!node.process().isAlive()) continue;
            try {
                java.nio.file.Files.deleteIfExists(node.data().resolve("diagnostic.done"));
                java.nio.file.Files.writeString(node.data().resolve("diagnostic.request"), phase);
                pending.add(node);
            } catch (IOException ex) { System.err.println("diagnostic signal unavailable: " + ex); }
        }
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        try {
            while (System.nanoTime() < end && pending.stream().anyMatch(node -> node.process().isAlive()
                    && !java.nio.file.Files.exists(node.data().resolve("diagnostic.done")))) Thread.sleep(50);
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
        for (var node : pending) {
            boolean complete = java.nio.file.Files.exists(node.data().resolve("diagnostic.done"));
            System.out.printf("diagnostic phase=%s pid=%d complete=%b%n", phase, node.process().pid(), complete);
            node.transcript().toString().lines().filter(line -> line.startsWith("rpc-metrics") || line.startsWith("jfr ")
                    || line.contains(" cpuMs=")).forEach(System.out::println);
        }
    }

    private int awaitPort(Child child) throws Exception {
        ClusterIntegrationTest.until(() -> !child.process().isAlive() ||
                child.transcript().toString().lines().anyMatch(s -> s.startsWith("READY ")));
        assertTrue(child.process().isAlive(), () -> "pid=" + child.process().pid()
                + " exit=" + child.process().exitValue() + "\n" + child.transcript() + "\n" + child.stderr());
        return child.transcript().toString().lines().filter(s -> s.startsWith("READY ")).findFirst()
                .map(s -> Integer.parseInt(s.substring(6))).orElseThrow();
    }

    private static void stop(Child child) throws Exception {
        Process process = child.process();
        boolean requested = process.isAlive();
        if (requested) process.destroyForcibly();
        assertTrue(process.waitFor(10, TimeUnit.SECONDS));
        child.reader().join(5000);
        child.errorReader().join(5000);
        assertFalse(child.reader().isAlive());
        assertFalse(child.errorReader().isAlive());
        System.out.printf("child exit pid=%d forcedByTest=%b code=%d stdout=%s stderr=%s%n",
                process.pid(), requested, process.exitValue(), lastLine(child.transcript()), lastLine(child.stderr()));
        if (!requested) System.err.println(child.stderr());
    }
}
