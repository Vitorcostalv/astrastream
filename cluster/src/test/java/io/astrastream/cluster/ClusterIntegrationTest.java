package io.astrastream.cluster;

import io.astrastream.broker.client.BrokerClient;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class ClusterIntegrationTest {
    @TempDir Path dir;

    static final byte[] KEY = new byte[32];
    static final ClusterConfig.Timing TIMING = new ClusterConfig.Timing(25, 320, 610, 170, 1500);

    static Map<Integer, InetSocketAddress> addresses() throws IOException {
        var host = InetAddress.getByName("127.0.0.1");
        try (var a = new ServerSocket(0, 8, host); var b = new ServerSocket(0, 8, host); var c = new ServerSocket(0, 8, host)) {
            return Map.of(1, new InetSocketAddress(host, a.getLocalPort()), 2, new InetSocketAddress(host, b.getLocalPort()),
                    3, new InetSocketAddress(host, c.getLocalPort()));
        }
    }

    private static final class Faults implements ClusterNode.ExchangeFilter {
        private final Set<Integer> isolated = ConcurrentHashMap.newKeySet();
        private final Map<String, AtomicInteger> counts = new ConcurrentHashMap<>();
        private final Map<Integer, Set<Integer>> observedLeaders = new ConcurrentHashMap<>();
        private final Set<Long> announced = ConcurrentHashMap.newKeySet();
        private boolean chaos;
        private final long seed = 20261214L;
        private final AtomicInteger dropped = new AtomicInteger(), duplicated = new AtomicInteger(), delayed = new AtomicInteger();

        @Override public Rpc.Reply exchange(int from, int to, int group, Rpc.Request request,
                                             ClusterNode.Outbound transport) throws IOException {
            if (isolated.contains(from) || isolated.contains(to)) throw new IOException("Injected network partition");
            int n = counts.computeIfAbsent(from + ":" + to + ":" + group, k -> new AtomicInteger()).incrementAndGet();
            int roll = (int) Math.floorMod(seed + n * 71L + from * 12L + to * 17L + group * 5L, 19L);
            if (chaos && roll == 3) { dropped.incrementAndGet(); throw new IOException("Injected RPC drop"); }
            if (chaos && (roll == 4 || roll == 5)) {
                delayed.incrementAndGet();
                java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(40 + roll));
            }
            Rpc.Reply response = transport.send();
            if (request instanceof Rpc.Append a && group == 0) {
                if (a.announcement() && response.success()) announced.add(a.term());
                observedLeaders.computeIfAbsent(Math.toIntExact(a.term()), ignored -> ConcurrentHashMap.newKeySet()).add(from);
            }
            if (chaos && roll == 6) { duplicated.incrementAndGet(); response = transport.send(); }
            if (isolated.contains(from) || isolated.contains(to)) throw new IOException("Injected reply drop");
            return response;
        }
    }

    private final class Fixture implements AutoCloseable {
        final Map<Integer, InetSocketAddress> addresses = addresses();
        final Map<Integer, ClusterNode> nodes = new HashMap<>();
        final Faults faults = new Faults();
        final Map<String, Integer> topics;

        Fixture(int partitions, boolean chaos) throws IOException {
            topics = Map.of("events", partitions);
            faults.chaos = chaos;
            try { for (int i = 1; i <= 3; i++) start(i); }
            catch (IOException ex) { try { close(); } catch (IOException e) { ex.addSuppressed(e); } throw ex; }
        }

        void start(int i) throws IOException {
            nodes.put(i, new ClusterNode(new ClusterConfig(i, "127.0.0.1", 0, "127.0.0.1", addresses,
                    dir.resolve(Integer.toString(i)), topics, KEY, TIMING), faults));
        }

        void stop(int i) throws IOException { var node = nodes.remove(i); if (node != null) node.close(); }

        int leader(int part, Set<Integer> allowed) throws Exception {
            AtomicInteger result = new AtomicInteger();
            until(() -> {
                var selected = nodes.entrySet().stream().filter(e -> allowed.contains(e.getKey()))
                        .filter(e -> status(e.getKey(), part).role().equals("LEADER") && status(e.getKey(), part).recentQuorum())
                        .map(Map.Entry::getKey).toList();
                if (selected.size() != 1) return false;
                result.set(selected.getFirst());
                return true;
            });
            return result.get();
        }

        ClusterClient.GroupStatus status(int node, int part) {
            try { return new ClusterClient("127.0.0.1", nodes.get(node).port()).status("events", part); }
            catch (IOException ex) { throw new java.io.UncheckedIOException(ex); }
        }

        long write(int node, int partition, int value) throws IOException {
            try (var client = new BrokerClient("127.0.0.1", nodes.get(node).port())) {
                return client.produce("events", partition, null, ByteBuffer.allocate(4).putInt(value).array()).offset();
            }
        }

        int[] values(int node, int part) {
            try {
                var batch = new ClusterClient("127.0.0.1", nodes.get(node).port()).fetchLocal("events", part, 0, 256, 4096);
                return batch.records().stream().mapToInt(r -> ByteBuffer.wrap(r.value()).getInt()).toArray();
            } catch (IOException ex) { throw new java.io.UncheckedIOException(ex); }
        }

        void verifyEveryNode(int part, int... values) throws Exception {
            until(() -> nodes.keySet().stream().allMatch(n -> Arrays.equals(values, values(n, part))));
            for (int n : nodes.keySet()) assertArrayEquals(values, values(n, part));
        }

        @Override public void close() throws IOException {
            IOException failure = null;
            for (var i : List.copyOf(nodes.keySet())) {
                try { stop(i); } catch (IOException ex) { if (failure == null) failure = ex; else failure.addSuppressed(ex); }
            }
            if (failure != null) throw failure;
        }
    }

    @Test void blockedPartitionMonitorDoesNotPreventAnotherPartitionFromReplicating() throws Exception {
        try (var f = new Fixture(2, false)) {
            int leader = f.leader(1, Set.of(1, 2, 3));
            int monitorId = System.identityHashCode(f.nodes.get(leader).group("events", 0));
            var threads = java.lang.management.ManagementFactory.getThreadMXBean();
            synchronized (f.nodes.get(leader).group("events", 0)) {
                // Confirm the scheduler is actually queued on partition 0, not merely between ticks.
                until(() -> Arrays.stream(threads.dumpAllThreads(false, false)).anyMatch(t ->
                        t.getThreadName().startsWith("astra-raft-tick-")
                                && t.getThreadState() == Thread.State.BLOCKED
                                && t.getLockInfo() != null && t.getLockInfo().getIdentityHashCode() == monitorId
                                && t.getLockOwnerId() == Thread.currentThread().threadId()));
                assertEquals(0, f.write(leader, 1, 611));
            }
            f.verifyEveryNode(1, 611);
        }
    }

    @Test void realTcpElectionFollowerAndLeaderRecoveryFullRestartAndIndependentPartitions() throws Exception {
        try (var f = new Fixture(2, false)) {
            int leader = f.leader(0, Set.of(1, 2, 3));
            int follower = leader % 3 + 1;
            try (var client = new BrokerClient("127.0.0.1", f.nodes.get(follower).port())) {
                assertEquals(2, client.describeTopic("events").partitions());
                assertEquals(Status.NOT_LEADER, assertThrows(BrokerException.class,
                        () -> client.produce("events", 0, null, new byte[0])).status());
                assertEquals(Status.NOT_LEADER, assertThrows(BrokerException.class,
                        () -> client.fetch("events", 0, 0, 4, 512)).status());
            }
            assertTrue(f.faults.announced.contains(f.status(leader, 0).term()));
            assertEquals(0, f.write(leader, 0, 101));
            f.verifyEveryNode(0, 101);
            int leader2 = f.leader(1, Set.of(1, 2, 3));
            assertEquals(0, f.write(leader2, 1, 701));
            f.verifyEveryNode(1, 701);
            f.stop(follower);
            assertEquals(1, f.write(leader, 0, 102));
            f.start(follower);
            f.verifyEveryNode(0, 101, 102);
            long term = f.status(leader, 0).term();
            f.stop(leader);
            var remaining = Set.copyOf(f.nodes.keySet());
            int successor = f.leader(0, remaining);
            assertTrue(f.status(successor, 0).term() > term);
            assertTrue(f.faults.announced.contains(f.status(successor, 0).term()));
            assertEquals(2, f.write(successor, 0, 103));
            f.start(leader);
            f.verifyEveryNode(0, 101, 102, 103);
            for (int id : List.of(1, 2, 3)) f.stop(id);
            for (int id : List.of(1, 2, 3)) f.start(id);
            int restarted = f.leader(0, Set.of(1, 2, 3));
            assertEquals(3, f.write(restarted, 0, 104));
            f.verifyEveryNode(0, 101, 102, 103, 104);
            f.verifyEveryNode(1, 701);
            try (var client = new BrokerClient("127.0.0.1", f.nodes.get(restarted).port())) {
                var batch = client.fetch("events", 0, 0, 100, 4096);
                assertEquals(4, batch.highWatermark());
                for (int i = 0; i < batch.records().size(); i++) assertEquals(i, batch.records().get(i).offset());
            }
            assertTrue(f.faults.observedLeaders.values().stream().allMatch(ids -> ids.size() == 1));
        }
    }

    @Test void minorityCannotWriteOrReadConsistentlyAndDivergenceIsReconciledUnderSeededFaults() throws Exception {
        try (var f = new Fixture(1, true); var worker = Executors.newFixedThreadPool(2)) {
            int original = f.leader(0, Set.of(1, 2, 3));
            assertEquals(0, f.write(original, 0, 11));
            f.verifyEveryNode(0, 11);
            f.faults.isolated.add(original);
            var oldWrite = worker.submit(() -> assertThrows(BrokerException.class, () -> f.write(original, 0, 99)).status());
            var oldRead = worker.submit(() -> {
                try (var c = new BrokerClient("127.0.0.1", f.nodes.get(original).port())) {
                    return assertThrows(BrokerException.class, () -> c.fetch("events", 0, 0, 100, 4096)).status();
                }
            });
            var majority = new java.util.HashSet<>(Set.of(1, 2, 3));
            majority.remove(original);
            int elected = f.leader(0, majority);
            assertNotEquals(original, elected);
            assertEquals(1, f.write(elected, 0, 12));
            assertEquals(Status.QUORUM_UNAVAILABLE, oldWrite.get(5, TimeUnit.SECONDS));
            assertEquals(Status.QUORUM_UNAVAILABLE, oldRead.get(5, TimeUnit.SECONDS));
            assertArrayEquals(new int[]{11}, f.values(original, 0));
            f.faults.isolated.clear();
            f.verifyEveryNode(0, 11, 12);
            int newLeader = f.leader(0, Set.of(1, 2, 3));
            assertEquals(2, f.write(newLeader, 0, 13));
            f.verifyEveryNode(0, 11, 12, 13);
            assertTrue(f.faults.dropped.get() > 0);
            assertTrue(f.faults.delayed.get() > 0);
            assertTrue(f.faults.duplicated.get() > 0);
            assertTrue(f.faults.observedLeaders.values().stream().allMatch(ids -> ids.size() == 1));
        }
    }

    @Test void identitiesAndAuthenticatedPeerFramesAreEnforced() throws Exception {
        try (var f = new Fixture(1, false)) {
            var key = KEY.clone();
            key[0] = 1;
            assertThrows(IOException.class, () -> ClusterNode.start(new ClusterConfig(2, "127.0.0.1", 0,
                    "127.0.0.1", f.addresses, dir.resolve("1"), f.topics, KEY, TIMING)));
            f.stop(1);
            assertThrows(IOException.class, () -> ClusterNode.start(new ClusterConfig(1, "127.0.0.1", 0,
                    "127.0.0.1", f.addresses, dir.resolve("1"), f.topics, key, TIMING)));
            f.start(1);
            int leader = f.leader(0, Set.of(1, 2, 3));
            var config = new ClusterConfig(1, "127.0.0.1", 0, "127.0.0.1", f.addresses, dir.resolve("rogue"), f.topics, key, TIMING);
            int target = leader == 1 ? 2 : leader;
            var peerAddr = f.addresses.get(target);
            try (var socket = new java.net.Socket("127.0.0.1", peerAddr.getPort())) {
                socket.setSoTimeout(2000);
                byte[] challenge = new byte[32];
                var in = new java.io.DataInputStream(socket.getInputStream());
                in.readFully(challenge);
                socket.getOutputStream().write(PeerWire.request(1, target, 0, new Rpc.Vote(999, 0, 0), challenge, config.secret()));
                assertEquals(-1, in.read());
            }
            assertTrue(f.status(leader, 0).term() < 999);
        }
    }

    static void until(BooleanSupplier done) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!done.getAsBoolean() && System.nanoTime() < end) Thread.sleep(10);
        assertTrue(done.getAsBoolean(), "condition was not reached");
    }
}
