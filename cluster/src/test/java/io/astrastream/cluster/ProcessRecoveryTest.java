package io.astrastream.cluster;

import io.astrastream.broker.client.BrokerClient;
import org.junit.jupiter.api.Test;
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
    private record Child(Process process, StringBuffer transcript, Thread reader) { }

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

    private static int leader(Map<Integer, Integer> ports) throws Exception {
        var selected = new AtomicInteger();
        ClusterIntegrationTest.until(() -> {
            var leaders = ports.entrySet().stream().filter(e -> {
                try {
                    var s = new ClusterClient("127.0.0.1", e.getValue()).status("events", 0);
                    return s.recentQuorum() && s.role().equals("LEADER");
                } catch (IOException ex) { return false; }
            }).map(Map.Entry::getKey).toList();
            if (leaders.size() == 1) selected.set(leaders.getFirst());
            return leaders.size() == 1;
        });
        return selected.get();
    }

    private Child start(int node, String peers) throws IOException {
        var java = ProcessHandle.current().info().command().orElseThrow();
        var cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var builder = new ProcessBuilder(java, "-cp", cp, ProcessProbe.class.getName(), "1")
                .redirectErrorStream(true);
        builder.environment().putAll(Map.of("ASTRA_NODE", Integer.toString(node), "ASTRA_PEERS", peers, "ASTRA_DATA",
                dir.resolve("data-" + node).toString(), "ASTRA_PORT", "0", "ASTRA_HOST", "127.0.0.1",
                "ASTRA_PEER_BIND", "127.0.0.1", "ASTRA_TOPICS", "events:1", "ASTRA_CLUSTER_KEY", "00".repeat(32)));
        Process process = builder.start();
        StringBuffer transcript = new StringBuffer();
        Thread reader = Thread.ofPlatform().daemon().name("raft-process-transcript-" + node).start(() -> {
            try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                for (String line; (line = lines.readLine()) != null; ) transcript.append(line).append('\n');
            } catch (IOException ex) {
                transcript.append("pipe ended: ").append(ex.getMessage()).append('\n');
            }
        });
        return new Child(process, transcript, reader);
    }

    private int awaitPort(Child child) throws Exception {
        ClusterIntegrationTest.until(() -> !child.process().isAlive() ||
                child.transcript().toString().lines().anyMatch(s -> s.startsWith("READY ")));
        assertTrue(child.process().isAlive(), child.transcript()::toString);
        return child.transcript().toString().lines().filter(s -> s.startsWith("READY ")).findFirst()
                .map(s -> Integer.parseInt(s.substring(6))).orElseThrow();
    }

    private static void stop(Child child) throws Exception {
        Process process = child.process();
        if (process.isAlive()) process.destroyForcibly();
        assertTrue(process.waitFor(10, TimeUnit.SECONDS));
        child.reader().join(5000);
        assertFalse(child.reader().isAlive());
    }
}
