package io.astrastream.broker.cli;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.client.BrokerClient;
import io.astrastream.broker.core.Models.TopicInfo;
import io.astrastream.broker.network.BrokerServer;
import io.astrastream.broker.protocol.BrokerException;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.concurrent.CountDownLatch;

public final class Main {
    private Main() { }

    public static void main(String[] args) {
        int exit = run(args, System.out, System.err);
        if (exit != 0) System.exit(exit);
    }

    static int run(String[] args, PrintStream output, PrintStream error) {
        try {
            String host = "127.0.0.1";
            int port = 9092;
            Path data = Path.of("data");
            boolean server = args.length > 0 && args[0].equals("server");
            int first = server ? 1 : 0;
            while (first < args.length && args[first].startsWith("--")) {
                if (first + 1 == args.length) throw new IllegalArgumentException("Missing option value");
                String value = args[first + 1];
                switch (args[first]) {
                    case "--host" -> host = value;
                    case "--port" -> port = Integer.parseInt(value);
                    case "--data" -> {
                        if (!server) throw new IllegalArgumentException("--data is for server only");
                        data = Path.of(value);
                    }
                    default -> throw new IllegalArgumentException("Unknown option");
                }
                first += 2;
            }
            if (server) {
                if (first != args.length) throw new IllegalArgumentException("Unexpected server argument");
                listen(BrokerConfig.defaults(data).bind(host, port), output);
            } else {
                if (first >= args.length) throw new IllegalArgumentException("Specify an AstraStream command");
                try (var client = new BrokerClient(host, port)) {
                    command(Arrays.copyOfRange(args, first, args.length), client, output);
                }
            }
            return 0;
        } catch (BrokerException ex) { error.println(ex.status() + ": " + ex.getMessage()); return 1; }
        catch (IllegalArgumentException ex) { error.println(ex.getMessage()); return 2; }
        catch (InterruptedException ex) { Thread.currentThread().interrupt(); return 1; }
        catch (IOException ex) { error.println(ex.getMessage()); return 1; }
    }

    @SuppressWarnings("try")
    private static void listen(BrokerConfig config, PrintStream output) throws IOException, InterruptedException {
        try (var server = BrokerServer.start(config)) {
            var latch = new CountDownLatch(1);
            Thread hook = new Thread(() -> {
                try { server.close(); }
                catch (IOException ex) { System.err.println("Could not close broker: " + ex.getMessage()); }
                finally { latch.countDown(); }
            }, "astrastream-shutdown");
            Runtime.getRuntime().addShutdownHook(hook);
            try {
                output.println("AstraStream listening on " + config.host() + ":" + server.port());
                latch.await();
            } finally {
                try { Runtime.getRuntime().removeShutdownHook(hook); }
                catch (IllegalStateException shutdownInProgress) {
                    // The JVM is already executing the hook.
                }
            }
        }
    }

    private static void command(String[] args, BrokerClient client, PrintStream output) throws IOException {
        switch (args[0]) {
            case "ping" -> { require(args, 1); client.ping(); output.println("PONG"); }
            case "topic" -> {
                if (args.length < 2) throw new IllegalArgumentException("Specify a topic command");
                switch (args[1]) {
                    case "create" -> { require(args, 4); printTopic(client.createTopic(args[2], Integer.parseInt(args[3])), output); }
                    case "list" -> { require(args, 2); client.listTopics().forEach(t -> printTopic(t, output)); }
                    case "describe" -> { require(args, 3); printTopic(client.describeTopic(args[2]), output); }
                    default -> throw new IllegalArgumentException("Unknown topic command");
                }
            }
            case "produce" -> {
                require(args, 3);
                var receipt = client.produce(args[1], null, null, args[2].getBytes(StandardCharsets.UTF_8));
                output.println("partition=" + receipt.partition() + " offset=" + receipt.offset() + " timestamp=" + receipt.timestampMillis());
            }
            case "consume" -> {
                require(args, 5);
                var batch = client.fetch(args[1], Integer.parseInt(args[2]), Long.parseLong(args[3]),
                        Integer.parseInt(args[4]), 4 << 20);
                batch.records().forEach(r -> output.println("offset=" + r.offset() + " valueHex=" + HexFormat.of().formatHex(r.value())));
                output.println("next=" + batch.nextOffset() + " highWatermark=" + batch.highWatermark());
            }
            default -> throw new IllegalArgumentException("Unknown command");
        }
    }

    private static void require(String[] args, int n) {
        if (args.length != n) throw new IllegalArgumentException("Wrong number of arguments");
    }

    private static void printTopic(TopicInfo topic, PrintStream output) {
        output.println(topic.name() + " partitions=" + topic.partitions() + " createdAt=" + topic.createdAtMillis());
    }
}
