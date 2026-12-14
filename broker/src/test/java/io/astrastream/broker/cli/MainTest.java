package io.astrastream.broker.cli;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.network.BrokerServer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class MainTest {
    @TempDir Path directory;
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private final ByteArrayOutputStream error = new ByteArrayOutputStream();

    private int run(String... args) {
        return Main.run(args, new PrintStream(output, true, StandardCharsets.UTF_8),
                new PrintStream(error, true, StandardCharsets.UTF_8));
    }

    @Test void exercisesPublicCliCommandsOverRealTcp() throws Exception {
        try (var broker = BrokerServer.start(BrokerConfig.defaults(directory).bind("127.0.0.1", 0))) {
            int port = broker.port();
            assertEquals(0, command(port, "ping"));
            assertEquals(0, command(port, "topic", "create", "payments", "3"));
            assertEquals(0, command(port, "topic", "list"));
            assertEquals(0, command(port, "topic", "describe", "payments"));
            assertEquals(0, command(port, "produce", "payments", "ok"));
            assertEquals(0, command(port, "consume", "payments", "0", "0", "2"));
            assertEquals(1, command(port, "topic", "describe", "absent"));
            assertEquals(2, command(port, "topic"));
            assertEquals(2, command(port, "topic", "bad"));
            assertEquals(2, command(port, "other"));
            assertEquals(2, command(port, "ping", "extra"));
            assertTrue(output.toString(StandardCharsets.UTF_8).contains("valueHex=6f6b"));
            assertTrue(error.toString(StandardCharsets.UTF_8).contains("TOPIC_NOT_FOUND"));
        }
    }

    @Test void serverCommandStartsAndStopsWhenCallerInterrupted() throws Exception {
        var result = new AtomicInteger(-1);
        Thread t = Thread.ofPlatform().start(() ->
                result.set(run("server", "--host", "127.0.0.1", "--port", "0", "--data", directory.toString())));
        try {
            long deadline = System.nanoTime() + 10_000_000_000L;
            while (output.size() == 0 && System.nanoTime() < deadline && t.isAlive()) Thread.sleep(20);
            assertTrue(output.toString(StandardCharsets.UTF_8).contains("listening"));
        } finally {
            t.interrupt();
            t.join(10_000);
        }
        assertFalse(t.isAlive());
        assertEquals(1, result.get());
        assertEquals(2, run());
        assertEquals(2, run("--port"));
        assertEquals(2, run("--random", "10", "ping"));
        assertEquals(2, run("--data", "dir", "ping"));
        assertEquals(2, run("server", "other"));
    }

    private int command(int port, String... args) {
        var list = new ArrayList<>(List.of("--port", Integer.toString(port)));
        list.addAll(List.of(args));
        return run(list.toArray(String[]::new));
    }
}
