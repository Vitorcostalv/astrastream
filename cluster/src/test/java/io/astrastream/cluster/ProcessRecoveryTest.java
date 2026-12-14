package io.astrastream.cluster;

import io.astrastream.broker.client.BrokerClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ProcessRecoveryTest {
    @TempDir Path dir;

    @Test void threeJvmProcessesRecoverWriteWithNoAckAfterLeaderIsKilled() throws Exception {
        var addresses = ClusterIntegrationTest.addresses();
        String peers = String.join(",", addresses.entrySet().stream()
                .map(e -> e.getKey() + "=127.0.0.1:" + e.getValue().getPort()).toList());
        Map<Integer, Process> nodes = new HashMap<>();
        Map<Integer, Integer> ports = new HashMap<>();
        try (var workers = Executors.newSingleThreadExecutor()) {
            try {
                for (int i = 1; i <= 3; i++) {
                    nodes.put(i, start(i, peers));
                    ports.put(i, awaitPort(i, nodes.get(i)));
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
                ClusterIntegrationTest.until(() -> output(leader).contains("QUORUM_AND_APPLICATION 1"));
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
                ports.put(leader, awaitPort(leader, nodes.get(leader)));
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
                for (Process node : nodes.values()) stop(node);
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

    private Process start(int node, String peers) throws IOException {
        var java = ProcessHandle.current().info().command().orElseThrow();
        var cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var builder = new ProcessBuilder(java, "-cp", cp, ProcessProbe.class.getName(), "1")
                .redirectErrorStream(true).redirectOutput(dir.resolve("process-" + node + ".log").toFile());
        builder.environment().putAll(Map.of("ASTRA_NODE", Integer.toString(node), "ASTRA_PEERS", peers, "ASTRA_DATA",
                dir.resolve("data-" + node).toString(), "ASTRA_PORT", "0", "ASTRA_HOST", "127.0.0.1",
                "ASTRA_PEER_BIND", "127.0.0.1", "ASTRA_TOPICS", "events:1", "ASTRA_CLUSTER_KEY", "00".repeat(32)));
        return builder.start();
    }

    private int awaitPort(int node, Process process) throws Exception {
        ClusterIntegrationTest.until(() -> !process.isAlive() || output(node).lines().anyMatch(s -> s.startsWith("READY ")));
        assertTrue(process.isAlive(), () -> output(node));
        return output(node).lines().filter(s -> s.startsWith("READY ")).findFirst()
                .map(s -> Integer.parseInt(s.substring(6))).orElseThrow();
    }

    private String output(int node) {
        try { return Files.readString(dir.resolve("process-" + node + ".log")); } catch (IOException ex) { return ""; }
    }

    private static void stop(Process process) throws Exception {
        if (process.isAlive()) process.destroyForcibly();
        assertTrue(process.waitFor(10, TimeUnit.SECONDS));
    }
}
