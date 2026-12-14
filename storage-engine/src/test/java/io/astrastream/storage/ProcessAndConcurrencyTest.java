package io.astrastream.storage;

import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.api.StoredRecord;
import io.astrastream.storage.config.StorageConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static io.astrastream.storage.StorageEngineTest.config;
import static org.junit.jupiter.api.Assertions.*;

class ProcessAndConcurrencyTest {
    @TempDir Path directory;

    @Test void acknowledgmentsSurviveForciblyTerminatedProcessAndExclusiveLock() throws Exception {
        Path data = directory.resolve("data");
        Path transcript = directory.resolve("acks.txt");
        Process producer = launch(data, transcript);
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (producer.isAlive() && System.nanoTime() < deadline && !Files.readString(transcript).contains("ACK 11"))
                Thread.sleep(20);
            assertTrue(producer.isAlive(), () -> "Producer exited: " + readUnchecked(transcript));
            var acknowledgments = Files.readAllLines(transcript);
            assertEquals(12, acknowledgments.size(), acknowledgments::toString);
            Path lockResult = directory.resolve("lock.txt");
            Process competing = launch(data, lockResult);
            try {
                assertTrue(competing.waitFor(15, TimeUnit.SECONDS));
                assertEquals(17, competing.exitValue(), () -> readUnchecked(lockResult));
                assertEquals("LOCKED", Files.readString(lockResult).trim());
            } finally { terminate(competing); }
        } finally { terminate(producer); }

        try (var reopened = StorageEngine.open(StorageConfig.defaults(data))) {
            for (int i = 0; i < 12; i++) {
                var record = reopened.read(i).orElseThrow();
                assertEquals("event-" + i, new String(record.value(), StandardCharsets.UTF_8));
            }
            assertEquals(12, reopened.append(null, new byte[0]));
        }
    }

    @Test void sixWritersAndThreeReadersKeepAllThreeThousandOffsetsAndPayloads() throws Exception {
        var config = config(directory, 8192, 512, 32);
        var acknowledged = new ConcurrentHashMap<Long, Integer>();
        try (var store = StorageEngine.open(config)) {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int writer = 0; writer < 6; writer++) {
                int base = writer * 500;
                tasks.add(() -> {
                    for (int i = 0; i < 500; i++) {
                        int value = base + i;
                        long offset = store.append(null, ByteBuffer.allocate(4).putInt(value).array());
                        assertNull(acknowledged.put(offset, value), "duplicate offset");
                    }
                    return null;
                });
            }
            for (int reader = 0; reader < 3; reader++) {
                tasks.add(() -> {
                    long next = 0;
                    for (int i = 0; i < 200; i++) {
                        for (StoredRecord record : store.readFrom(next, 50)) {
                            assertEquals(next++, record.offset());
                            int value = ByteBuffer.wrap(record.value()).getInt();
                            assertTrue(value >= 0 && value < 3000);
                        }
                    }
                    return null;
                });
            }
            var pool = Executors.newFixedThreadPool(tasks.size());
            try {
                for (var future : pool.invokeAll(tasks, 30, TimeUnit.SECONDS)) future.get();
            } finally { pool.shutdownNow(); }
        }
        assertEquals(3000, acknowledged.size());
        try (var reopened = StorageEngine.open(config)) {
            var records = reopened.readFrom(0, 3000);
            assertEquals(3000, records.size());
            for (int i = 0; i < records.size(); i++) {
                assertEquals(i, records.get(i).offset());
                assertEquals(acknowledged.get((long) i), ByteBuffer.wrap(records.get(i).value()).getInt());
            }
        }
    }

    private static String readUnchecked(Path path) {
        try { return Files.readString(path); }
        catch (java.io.IOException ex) { throw new java.io.UncheckedIOException(ex); }
    }

    private static Process launch(Path data, Path stdout) throws Exception {
        var tests = Path.of(StorageProcessProbe.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var main = Path.of(StorageEngine.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var java = ProcessHandle.current().info().command().orElseThrow();
        return new ProcessBuilder(java, "-cp", tests + File.pathSeparator + main,
                StorageProcessProbe.class.getName(), data.toString())
                .redirectErrorStream(true).redirectOutput(stdout.toFile()).start();
    }

    private static void terminate(Process process) throws InterruptedException {
        if (process.isAlive()) process.destroyForcibly();
        assertTrue(process.waitFor(15, TimeUnit.SECONDS), "child process did not exit");
    }
}
