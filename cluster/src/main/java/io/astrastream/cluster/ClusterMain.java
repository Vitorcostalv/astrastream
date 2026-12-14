package io.astrastream.cluster;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

public final class ClusterMain {
    private ClusterMain() { }

    public static void main(String[] args) {
        try {
            if (args.length == 5 && args[0].equals("status")) {
                var client = new ClusterClient(args[1], Integer.parseInt(args[2]));
                System.out.println(client.status(args[3], Integer.parseInt(args[4])));
            } else if (args.length == 7 && args[0].equals("fetch-local")) {
                var client = new ClusterClient(args[1], Integer.parseInt(args[2]));
                var result = client.fetchLocal(args[3], Integer.parseInt(args[4]), Long.parseLong(args[5]),
                        Integer.parseInt(args[6]), 4 << 20);
                result.records().forEach(r -> System.out.println("offset=" + r.offset() + " valueHex=" + HexFormat.of().formatHex(r.value())));
                System.out.println("STALE LOCAL READ next=" + result.nextOffset());
            } else if (args.length == 0 || args.length == 1 && args[0].equals("server")) {
                serve(fromEnvironment(System.getenv()));
            } else throw new IllegalArgumentException("Usage: server | status HOST PORT TOPIC PARTITION | fetch-local HOST PORT TOPIC PARTITION OFFSET LIMIT");
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
        catch (IOException | IllegalArgumentException ex) {
            System.err.println(ex.getMessage());
            System.exit(1);
        }
    }

    @SuppressWarnings("try")
    private static void serve(ClusterConfig config) throws IOException, InterruptedException {
        try (var node = ClusterNode.start(config)) {
            var done = new CountDownLatch(1);
            var hook = new Thread(() -> {
                try { node.close(); }
                catch (IOException ex) { System.err.println("Cluster shutdown failed: " + ex.getMessage()); }
                finally { done.countDown(); }
            }, "astra-cluster-shutdown");
            Runtime.getRuntime().addShutdownHook(hook);
            try {
                System.out.println("AstraStream node " + node.node() + " listening on " + node.port());
                done.await();
            } finally {
                try { Runtime.getRuntime().removeShutdownHook(hook); }
                catch (IllegalStateException shutdownInProgress) { /* JVM is already running the hook. */ }
            }
        }
    }

    static ClusterConfig fromEnvironment(Map<String, String> env) {
        var peers = new HashMap<Integer, InetSocketAddress>();
        for (String item : required(env, "ASTRA_PEERS").split(",", -1)) {
            int equals = item.indexOf('='), colon = item.lastIndexOf(':');
            if (equals < 1 || colon <= equals + 1) throw new IllegalArgumentException("Invalid ASTRA_PEERS");
            int id = Integer.parseInt(item.substring(0, equals));
            String host = item.substring(equals + 1, colon);
            int port = Integer.parseInt(item.substring(colon + 1));
            if (peers.put(id, InetSocketAddress.createUnresolved(host, port)) != null)
                throw new IllegalArgumentException("Duplicate peer ID");
        }
        var topics = new HashMap<String, Integer>();
        for (String item : env.getOrDefault("ASTRA_TOPICS", "events:1").split(",", -1)) {
            String[] fields = item.split(":", -1);
            if (fields.length != 2 || topics.put(fields[0], Integer.parseInt(fields[1])) != null)
                throw new IllegalArgumentException("Invalid or duplicate configured topic");
        }
        return new ClusterConfig(Integer.parseInt(required(env, "ASTRA_NODE")), env.getOrDefault("ASTRA_HOST", "127.0.0.1"),
                Integer.parseInt(env.getOrDefault("ASTRA_PORT", "9092")), env.getOrDefault("ASTRA_PEER_BIND", "127.0.0.1"),
                peers, Path.of(required(env, "ASTRA_DATA")), topics, HexFormat.of().parseHex(required(env, "ASTRA_CLUSTER_KEY")),
                ClusterConfig.Timing.defaults());
    }

    private static String required(Map<String, String> env, String key) {
        String value = env.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + key);
        return value;
    }
}
