package io.astrastream.cluster;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

/** Test-only, bounded JFR and RPC observations. Does not change transport, clocks or decisions. */
final class ProcessDiagnostics implements AutoCloseable {
    private record Route(int group, int to) { }
    private static final class Counters {
        final LongAdder attempts = new LongAdder(), replies = new LongAdder(), errors = new LongAdder();
        final AtomicLong lastAppend = new AtomicLong(), maxAppendGap = new AtomicLong(), maxRpc = new AtomicLong();
    }
    private final Map<Route, Counters> routes = new ConcurrentHashMap<>();
    private final Recording recording;
    private final Thread sampler;
    private final Path dir;

    ProcessDiagnostics(Path dir) {
        this.dir = dir;
        recording = new Recording();
        recording.setToDisk(true);
        recording.setMaxSize(16L << 20);
        recording.setMaxAge(Duration.ofMinutes(3));
        recording.enable("jdk.FileForce").withThreshold(Duration.ofMillis(1)).withStackTrace();
        recording.enable("jdk.JavaMonitorEnter").withThreshold(Duration.ofMillis(25)).withStackTrace();
        recording.enable("jdk.SocketRead").withThreshold(Duration.ofMillis(25)).withStackTrace();
        recording.enable("jdk.GarbageCollection").withoutStackTrace();
        recording.start();
        sampler = Thread.ofPlatform().daemon().name("raft-diagnostics").start(this::capture);
    }

    Rpc.Reply exchange(int to, int group, Rpc.Request request, ClusterNode.Outbound rpc) throws IOException {
        var c = routes.computeIfAbsent(new Route(group, to), ignored -> new Counters());
        long start = System.nanoTime();
        if (request instanceof Rpc.Append) {
            long prior = c.lastAppend.getAndSet(start);
            if (prior != 0) c.maxAppendGap.accumulateAndGet(start - prior, Math::max);
        }
        c.attempts.increment();
        try {
            var reply = rpc.send();
            c.replies.increment();
            return reply;
        } catch (IOException e) {
            c.errors.increment();
            throw e;
        } finally {
            c.maxRpc.accumulateAndGet(System.nanoTime() - start, Math::max);
        }
    }

    private void capture() {
        var signal = dir.resolve("diagnostic.request");
        try {
            while (!Thread.currentThread().isInterrupted()) {
                if (!Files.deleteIfExists(signal)) { Thread.sleep(75); continue; }
                var jfr = dir.resolve("diagnostic.jfr");
                var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
                var threads = ManagementFactory.getThreadMXBean();
                long[] deadlocked = threads.findDeadlockedThreads();
                System.out.printf("%s pid=%d cpuMs=%.1f heapBytes=%d threads=%d deadlocked=%d%n", Instant.now(),
                        ProcessHandle.current().pid(), os.getProcessCpuTime() / 1e6,
                        ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed(),
                        threads.getThreadCount(), deadlocked == null ? 0 : deadlocked.length);
                routes.forEach((r, c) -> System.out.printf(java.util.Locale.ROOT,
                        "rpc-metrics group=%d to=%d attempts=%d replies=%d errors=%d maxAppendGapMs=%.3f maxRpcMs=%.3f%n",
                        r.group(), r.to(), c.attempts.sum(), c.replies.sum(), c.errors.sum(),
                        c.maxAppendGap.get() / 1e6, c.maxRpc.get() / 1e6));
                recording.dump(jfr);
                summarize(jfr);
                Files.writeString(dir.resolve("diagnostic.done"), "ok");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException ex) {
            ex.printStackTrace(System.err);
        }
    }

    private static void summarize(Path jfr) throws IOException {
        Map<String, List<Long>> durations = new HashMap<>();
        Map<String, String> slowest = new HashMap<>();
        Map<String, Long> maximum = new HashMap<>();
        try (var events = new RecordingFile(jfr)) {
            while (events.hasMoreEvents()) {
                var event = events.readEvent();
                var thread = event.getThread();
                String type = event.getEventType().getName();
                String name = thread == null ? "unknown" : thread.getJavaName();
                String key = type + ":" + (name == null ? "unknown" : name.replaceFirst("[0-9]+$", ""));
                var values = durations.computeIfAbsent(key, ignored -> new java.util.ArrayList<>());
                long nanos = event.getDuration().toNanos();
                long previous = maximum.getOrDefault(key, -1L);
                values.add(nanos);
                if (nanos >= previous) {
                    maximum.put(key, nanos);
                    var frames = event.getStackTrace();
                    var location = frames == null ? List.of() : frames.getFrames().stream().limit(7)
                            .map(f -> f.getMethod().getType().getName() + "." + f.getMethod().getName()).toList();
                    var owner = event.hasField("previousOwner") ? event.<jdk.jfr.consumer.RecordedThread>getValue("previousOwner") : null;
                    slowest.put(key, event.getStartTime() + " previousOwner="
                            + (owner == null ? "-" : owner.getJavaName()) + " " + location);
                }
            }
        }
        durations.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            var values = entry.getValue();
            double max = maximum.get(entry.getKey()) / 1e6;
            values.sort(null);
            System.out.printf(java.util.Locale.ROOT, "jfr %s samples=%d p95Ms=%.3f maxMs=%.3f slowest=%s%n",
                    entry.getKey(), values.size(), values.get((int) Math.ceil(values.size() * .95) - 1) / 1e6,
                    max, slowest.get(entry.getKey()));
        });
    }

    @Override public void close() {
        sampler.interrupt();
        try { sampler.join(3000); }
        catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
        finally { recording.close(); }
    }
}
