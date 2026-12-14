package io.astrastream.cluster;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

public record ClusterConfig(int node, String publicHost, int publicPort, String peerBind,
                            Map<Integer, InetSocketAddress> peers, Path directory,
                            Map<String, Integer> topics, byte[] secret, Timing timing) {
    public static final int MAX_GROUPS = 16;
    public static final int MAX_EVENT_BYTES = 1 << 20;
    public static final int QUORUM = 2;

    public record Timing(int tickMs, int electionMinMs, int electionMaxMs, int peerTimeoutMs, int clientTimeoutMs) {
        public Timing {
            if (tickMs < 5 || electionMinMs < 4L * tickMs || electionMaxMs <= electionMinMs ||
                peerTimeoutMs < tickMs || peerTimeoutMs >= electionMinMs || clientTimeoutMs < electionMaxMs ||
                clientTimeoutMs > 30_000 || electionMaxMs > 10_000)
                throw new IllegalArgumentException("Invalid Raft timeouts");
        }
        public static Timing defaults() { return new Timing(35, 450, 900, 220, 2000); }
    }

    public ClusterConfig {
        peers = Map.copyOf(peers);
        topics = Map.copyOf(topics);
        secret = Objects.requireNonNull(secret, "secret").clone();
        directory = Objects.requireNonNull(directory, "directory").toAbsolutePath().normalize();
        Objects.requireNonNull(timing, "timing");
        if (!membershipId(node) || peers.size() != 3 || peers.keySet().stream().anyMatch(i -> !membershipId(i)) ||
            peers.values().stream().distinct().count() != 3 || peers.values().stream().anyMatch(a -> a.getPort() == 0) ||
            publicHost.isBlank() || peerBind.isBlank() || publicPort < 0 || publicPort > 65535 ||
            topics.isEmpty() || secret.length != 32) throw new IllegalArgumentException("Invalid membership or bindings");
        int count = 0;
        for (var topic : topics.entrySet()) {
            if (!topic.getKey().matches("[a-z0-9][a-z0-9_.-]{0,63}") || topic.getValue() < 1 || topic.getValue() > MAX_GROUPS)
                throw new IllegalArgumentException("Invalid configured topic");
            count += topic.getValue();
        }
        if (count > MAX_GROUPS) throw new IllegalArgumentException("Too many configured groups");
    }

    static boolean membershipId(int id) { return id >= 1 && id <= 3; }
    @Override public byte[] secret() { return secret.clone(); }

    Map<String, Integer> groupNames() {
        Map<String, Integer> result = new LinkedHashMap<>();
        new TreeMap<>(topics).forEach((name, count) -> {
            for (int p = 0; p < count; p++) result.put(name + "/" + p, result.size());
        });
        return result;
    }
}
