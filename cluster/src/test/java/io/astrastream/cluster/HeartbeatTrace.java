package io.astrastream.cluster;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Bounded in-memory trace plus file gates used only by the forked JVM tests. */
final class HeartbeatTrace implements ClusterTrace, AutoCloseable {
    private static final int LIMIT = 14_000;
    private final ArrayDeque<Point> points = new ArrayDeque<>();
    private final Path dir;
    private final boolean controlled;
    private final AtomicBoolean responseClaimed = new AtomicBoolean(), checkpointClaimed = new AtomicBoolean();
    private volatile ClusterNode node;
    private volatile long blockedThread;
    private volatile int gatedPeer;
    private final Thread reactor;

    HeartbeatTrace(Path dir, boolean controlled) {
        this.dir = dir;
        this.controlled = controlled;
        reactor = Thread.ofPlatform().daemon().name("heartbeat-trace-control").start(this::react);
    }

    void attach(ClusterNode cluster) { node = cluster; }

    @Override public void record(Point point) {
        synchronized (points) {
            if (points.size() == LIMIT) points.removeFirst();
            points.addLast(point);
        }
        if (!controlled || point.group() != 0) return;
        if (point.stage().equals("TCP_RESPONSE_RECEIVED") && point.op().equals("HEARTBEAT")
                && exists("pause.response") && responseClaimed.compareAndSet(false, true)) {
            gatedPeer = point.peer();
            blockedThread = Thread.currentThread().threadId();
            write("response.paused", row(point));
            awaitGate("release.response");
        }
        if (point.stage().equals("REPLY_LOCK_ACQUIRED") && point.peer() != gatedPeer)
            holdCheckpoint("REPLY", point.group());
    }

    @Override public void checkpoint(int group, RaftGroup.Checkpoint stage, long index) {
        if (controlled) holdCheckpoint(stage.name(), group);
    }

    private void holdCheckpoint(String stage, int group) {
        if (group == 0 && exists("hold." + stage) && checkpointClaimed.compareAndSet(false, true)) {
            write("monitor.held", Thread.currentThread().getName() + " stage=" + stage);
            awaitGate("release.monitor");
        }
    }

    private void react() {
        boolean startedHolder = false;
        boolean ownerCaptured = false;
        try {
            while (!Thread.currentThread().isInterrupted()) {
                var current = node;
                if (controlled && current != null && !startedHolder && exists("hold.MONITOR")) {
                    startedHolder = true;
                    Thread.ofPlatform().daemon().name("test-monitor-owner").start(() -> {
                        try {
                            synchronized (current.group("events", 0)) { holdCheckpoint("MONITOR", 0); }
                        } catch (IOException e) { write("owner.error", e.toString()); }
                    });
                }
                if (controlled && current != null && blockedThread != 0 && !ownerCaptured && exists("release.response")) {
                    var bean = ManagementFactory.getThreadMXBean();
                    var waiter = bean.getThreadInfo(blockedThread, 24);
                    if (waiter != null && waiter.getThreadState() == Thread.State.BLOCKED
                            && waiter.getLockOwnerId() > 0 && waiter.getLockInfo() != null
                            && waiter.getLockInfo().getClassName().equals(RaftGroup.class.getName())) {
                        var owner = bean.getThreadInfo(waiter.getLockOwnerId(), 24);
                        write("monitor.owner", "waiter=" + waiter.getThreadName() + " owner=" + waiter.getLockOwnerName()
                                + " monitor=" + waiter.getLockInfo() + " inFlight=" + current.flightActive(0, gatedPeer)
                                + "\nwaiter-stack=" + Arrays.toString(waiter.getStackTrace())
                                + "\nowner-stack=" + (owner == null ? "<exited>" : Arrays.toString(owner.getStackTrace())));
                        ownerCaptured = true;
                    }
                }
                if (exists("trace.request")) {
                    Files.deleteIfExists(dir.resolve("trace.request"));
                    java.util.List<Point> snapshot;
                    synchronized (points) { snapshot = java.util.List.copyOf(points); }
                    try (var out = Files.newBufferedWriter(dir.resolve("heartbeat.tsv"))) {
                        for (Point p : snapshot) { out.write(row(p)); out.newLine(); }
                    }
                    write("trace.done", Integer.toString(snapshot.size()));
                }
                Thread.sleep(controlled ? 8 : 75);
            }
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
        catch (IOException ex) { ex.printStackTrace(System.err); }
    }

    private boolean exists(String name) { return Files.exists(dir.resolve(name)); }
    private void awaitGate(String label) {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!exists(label) && System.nanoTime() < limit && !Thread.currentThread().isInterrupted())
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
    }

    private void write(String name, String value) {
        Path tmp = dir.resolve(name + ".tmp");
        try {
            Files.writeString(tmp, value);
            Files.move(tmp, dir.resolve(name), java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ex) { ex.printStackTrace(System.err); }
    }

    private static String row(Point p) {
        return String.join("\t", p.utc().toString(), Long.toString(p.nano()), Integer.toString(p.node()),
                Integer.toString(p.group()), Integer.toString(p.partition()), Integer.toString(p.peer()),
                Long.toString(p.sequence()), Long.toString(p.term()), p.role(), p.op(),
                Long.toString(p.previous()), Long.toString(p.lastSent()), p.stage(), Long.toString(p.durationNs()),
                Integer.toString(p.sourcePort()), p.thread());
    }

    @Override public void close() { reactor.interrupt(); }
}
