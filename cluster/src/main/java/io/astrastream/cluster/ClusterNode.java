package io.astrastream.cluster;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.Models.TopicInfo;
import io.astrastream.broker.network.BrokerServer;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import io.astrastream.broker.protocol.Wire;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.astrastream.broker.protocol.Wire.*;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.WRITE;

public final class ClusterNode implements Closeable {
    public static final int FETCH_LOCAL = 7, GROUP_STATUS = 8;
    private static final System.Logger LOG = System.getLogger(ClusterNode.class.getName());
    private final ClusterConfig config;
    private final Map<String, Integer> groupIds;
    private final Map<String, AtomicInteger> roundRobin = new ConcurrentHashMap<>();
    private final FileChannel lock;
    private final List<RaftGroup> groups = new ArrayList<>();
    private final ScheduledThreadPoolExecutor scheduler;
    private final ThreadPoolExecutor outbound = new ThreadPoolExecutor(8, 8, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(32), Thread.ofPlatform().name("astra-peer-tx-", 0).factory());
    private final AtomicBoolean[][] inFlight;
    private final ClusterTrace trace;
    private final int[] partitions;
    private final TraceFlight[][] flights;
    private final long[] nextTick;
    private final java.util.concurrent.atomic.AtomicLong sequences = new java.util.concurrent.atomic.AtomicLong();
    private record TraceFlight(long sequence, long start, Rpc.Request request) { }
    private PeerNetwork peers;
    private BrokerServer broker;
    private volatile boolean closing;
    private final ExchangeFilter filter;
    private final java.util.function.LongConsumer afterApplied;

    @FunctionalInterface interface ExchangeFilter {
        Rpc.Reply exchange(int from, int to, int group, Rpc.Request request, Outbound transport) throws IOException;
    }
    @FunctionalInterface interface Outbound { Rpc.Reply send() throws IOException; }

    public static ClusterNode start(ClusterConfig config) throws IOException {
        return new ClusterNode(config, (from, to, group, request, transport) -> transport.send());
    }

    ClusterNode(ClusterConfig config, ExchangeFilter filter) throws IOException {
        this(config, filter, ignored -> { });
    }

    ClusterNode(ClusterConfig config, ExchangeFilter filter, java.util.function.LongConsumer afterApplied)
            throws IOException {
        this(config, filter, afterApplied, (stage, index) -> { });
    }

    ClusterNode(ClusterConfig config, ExchangeFilter filter, java.util.function.LongConsumer afterApplied,
                RaftGroup.Observer observer) throws IOException {
        this(config, filter, afterApplied, observer, ClusterTrace.NONE);
    }

    ClusterNode(ClusterConfig config, ExchangeFilter filter, java.util.function.LongConsumer afterApplied,
                RaftGroup.Observer observer, ClusterTrace trace) throws IOException {
        this.trace = trace;
        this.config = config;
        this.filter = filter;
        this.afterApplied = afterApplied;
        groupIds = config.groupNames();
        partitions = new int[groupIds.size()];
        groupIds.forEach((name, index) -> partitions[index] = Integer.parseInt(name.substring(name.lastIndexOf('/') + 1)));
        flights = new TraceFlight[groupIds.size()][4];
        nextTick = new long[groupIds.size()];
        // One periodic task per group, bounded by ClusterConfig.MAX_GROUPS.
        // A group blocked on durable storage cannot stop another group's tick.
        scheduler = new ScheduledThreadPoolExecutor(groupIds.size(),
                Thread.ofPlatform().name("astra-raft-tick-", 0).factory());
        inFlight = new AtomicBoolean[groupIds.size()][4];
        for (var row : inFlight) for (int i = 1; i <= 3; i++) row[i] = new AtomicBoolean();
        Files.createDirectories(config.directory());
        lock = FileChannel.open(config.directory().resolve(".cluster.lock"), java.nio.file.StandardOpenOption.CREATE, WRITE, NOFOLLOW_LINKS);
        try {
            try { if (lock.tryLock() == null) throw new IOException("Cluster directory already locked"); }
            catch (OverlappingFileLockException ex) { throw new IOException("Cluster directory already locked", ex); }
            identity();
            for (int group = 0; group < groupIds.size(); group++) {
                Path dir = config.directory().resolve("group-" + group);
                int groupIndex = group;
                groups.add(new RaftGroup(config.node(), config.timing(), dir, (stage, index) -> {
                    observer.reached(stage, index);
                    trace.checkpoint(groupIndex, stage, index);
                }));
            }
            peers = new PeerNetwork(config, List.copyOf(groups), trace, partitions);
            broker = BrokerServer.startService(BrokerConfig.defaults(config.directory()).bind(config.publicHost(), config.publicPort()),
                    this::handle);
            for (int i = 0; i < groups.size(); i++) {
                int group = i;
                if (trace != ClusterTrace.NONE) nextTick[group] = System.nanoTime();
                scheduler.scheduleWithFixedDelay(() -> tick(group), 0, config.timing().tickMs(), TimeUnit.MILLISECONDS);
            }
        } catch (IOException | RuntimeException ex) {
            try { close(); } catch (IOException clean) { ex.addSuppressed(clean); }
            throw ex;
        }
    }

    private void identity() throws IOException {
        Path path = config.directory().resolve("cluster.identity");
        byte[] expected;
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            String marker = "astra-cluster-v1\n" + config.node() + "\n" + new TreeMap<>(config.topics()) + "\n" +
                    HexFormat.of().formatHex(digest.digest(config.secret())) + "\n";
            expected = marker.getBytes(StandardCharsets.US_ASCII);
        } catch (NoSuchAlgorithmException ex) { throw new IOException("SHA-256 unavailable", ex); }
        if (Files.exists(path, NOFOLLOW_LINKS)) {
            if (!Files.isRegularFile(path, NOFOLLOW_LINKS) || Files.size(path) != expected.length ||
                    !MessageDigest.isEqual(Files.readAllBytes(path), expected))
                throw new IOException("Cluster identity, topics or shared key do not match this directory");
        } else {
            try (var files = Files.list(path.getParent())) {
                if (files.anyMatch(p -> !p.getFileName().toString().equals(".cluster.lock") &&
                        !p.getFileName().toString().startsWith(".raft-")))
                    throw new IOException("Cluster identity missing in populated directory");
            }
            RaftDisk.atomic(path, expected, false);
        }
    }

    private void event(String stage, int group, int peer, TraceFlight flight, RaftGroup.Metrics local, long duration) {
        trace.emit(stage, config.node(), group, partitions[group], peer, flight == null ? 0 : flight.sequence(),
                flight == null ? null : flight.request(), local, duration, 0);
    }

    private void tick(int index) {
        if (closing) return;
        RaftGroup group = groups.get(index);
        boolean tracing = trace != ClusterTrace.NONE;
        long begin = tracing ? System.nanoTime() : 0;
        if (tracing) {
            event("TICK_STARTED", index, 0, null, null, Math.max(0, begin - nextTick[index]));
            synchronized (group) {
                var before = group.metrics();
                event("TICK_LOCK_ACQUIRED", index, 0, null, before, System.nanoTime() - begin);
                group.tick();
                var after = group.metrics();
                if (before.term() != after.term() || before.role() != after.role())
                    event("TICK_ROLE_OR_TERM_CHANGED", index, 0, null, after, 0);
            }
        } else group.tick();
        for (int peer = 1; peer <= 3; peer++) {
            if (peer == config.node()) continue;
            if (!inFlight[index][peer].compareAndSet(false, true)) {
                if (tracing) {
                    TraceFlight active = flights[index][peer];
                    if (active != null) event("INFLIGHT_SKIPPED", index, peer, active, null,
                            System.nanoTime() - active.start());
                }
                continue;
            }
            Rpc.Request request = group.request(peer);
            if (request == null) inFlight[index][peer].set(false);
            else {
                TraceFlight f = tracing ? new TraceFlight(sequences.incrementAndGet(), System.nanoTime(), request) : null;
                if (tracing) {
                    flights[index][peer] = f; // written/read by this group's scheduler, observed by worker via submission
                    event("INFLIGHT_SET", index, peer, f, null, 0);
                }
                schedule(index, peer, request, f);
            }
        }
        if (tracing) {
            long end = System.nanoTime();
            event("TICK_FINISHED", index, 0, null, null, end - begin);
            nextTick[index] = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.timing().tickMs());
            event("TICK_SCHEDULED", index, 0, null, null, TimeUnit.MILLISECONDS.toNanos(config.timing().tickMs()));
        }
    }

    private void schedule(int i, int peer, Rpc.Request request, TraceFlight flight) {
        try {
            outbound.execute(() -> {
                try {
                    long start = System.nanoTime();
                    if (flight != null) event("OUTBOUND_STARTED", i, peer, flight, null, start - flight.start());
                    Rpc.Reply reply = filter.exchange(config.node(), peer, i, request,
                            () -> peers.exchange(i, peer, request, flight == null ? 0 : flight.sequence()));
                    var group = groups.get(i);
                    long received = System.nanoTime();
                    if (flight == null) group.reply(peer, request, reply, received - start);
                    else {
                        event("REPLY_LOCK_WAIT_STARTED", i, peer, flight, null, 0);
                        synchronized (group) {
                            long acquired = System.nanoTime();
                            event("REPLY_LOCK_ACQUIRED", i, peer, flight, group.metrics(), acquired - received);
                            group.reply(peer, request, reply, received - start);
                            event("REPLY_COMPLETED", i, peer, flight, group.metrics(), System.nanoTime() - acquired);
                        }
                    }
                } catch (IOException | RuntimeException ex) {
                    if (flight != null) event("OUTBOUND_ERROR", i, peer, flight, null, System.nanoTime() - flight.start());
                    groups.get(i).rpcFailed();
                } finally {
                    // Observe the decision immediately before making the slot available, preserving order.
                    if (flight != null) event("INFLIGHT_RELEASED", i, peer, flight, null, System.nanoTime() - flight.start());
                    inFlight[i][peer].set(false);
                }
            });
        } catch (RejectedExecutionException ex) {
            if (flight != null) event("OUTBOUND_QUEUE_REJECTED", i, peer, flight, null, System.nanoTime() - flight.start());
            inFlight[i][peer].set(false);
            groups.get(i).rpcFailed();
        }
    }

    boolean flightActive(int group, int peer) { return inFlight[group][peer].get(); }

    public int port() { return broker.port(); }
    public int node() { return config.node(); }
    RaftGroup.Metrics metrics(String topic, int partition) throws BrokerException { return group(topic, partition).metrics(); }

    private Frame handle(Frame request) {
        var read = new Reader(request.payload());
        var write = new Writer().u16(Status.SUCCESS.ordinal());
        try {
            if (closing) throw new BrokerException(Status.BROKER_UNAVAILABLE, "Cluster node shutting down");
            switch (request.operation()) {
                case PING -> read.end();
                case CREATE -> {
                    String name = read.string(BrokerConfig.MAX_NAME);
                    read.i32();
                    read.end();
                    if (config.topics().containsKey(name))
                        throw new BrokerException(Status.TOPIC_ALREADY_EXISTS, "Topic is configured in fixed membership");
                    throw new BrokerException(Status.INVALID_REQUEST, "Cluster topics must be configured on all nodes before bootstrap");
                }
                case LIST -> {
                    read.end();
                    write.i32(config.topics().size());
                    new TreeMap<>(config.topics()).forEach((name, count) -> write.topic(new TopicInfo(name, count, 0)));
                }
                case DESCRIBE -> {
                    String topic = read.string(BrokerConfig.MAX_NAME);
                    read.end();
                    write.topic(new TopicInfo(topic, partitionCount(topic), 0));
                }
                case PRODUCE -> {
                    String topic = read.string(BrokerConfig.MAX_NAME);
                    int partition = read.i32();
                    var blobs = read.blobs(ClusterConfig.MAX_EVENT_BYTES);
                    read.end();
                    int partitions = partitionCount(topic);
                    if (partition == -1) partition = blobs.key() == null
                            ? roundRobin.computeIfAbsent(topic, ignored -> new AtomicInteger()).getAndUpdate(i -> (i + 1) % partitions)
                            : Math.floorMod(Arrays.hashCode(blobs.key()), partitions);
                    long now = System.currentTimeMillis();
                    long offset = group(topic, partition).propose(Projection.command(now, blobs.key(), blobs.value()));
                    afterApplied.accept(offset);
                    write.string(topic).i32(partition).i64(offset).i64(now);
                }
                case FETCH, FETCH_LOCAL -> {
                    String topic = read.string(BrokerConfig.MAX_NAME);
                    int partition = read.i32();
                    long offset = read.i64();
                    int maxRecords = read.i32(), maxBytes = read.i32();
                    read.end();
                    // Reject malformed requests before proposing a quorum barrier.
                    if (offset < 0) throw new BrokerException(Status.OFFSET_OUT_OF_RANGE, "Negative offset");
                    if (maxRecords < 1 || maxRecords > 256 || maxBytes < 1 || maxBytes > (4 << 20))
                        throw new BrokerException(Status.INVALID_REQUEST, "FETCH limits outside cluster configuration");
                    var batch = group(topic, partition).fetch(request.operation() == FETCH, offset, maxRecords, maxBytes);
                    write.i64(batch.highWatermark()).i64(batch.nextOffset()).i32(batch.records().size());
                    batch.records().forEach(write::record);
                }
                case GROUP_STATUS -> {
                    String topic = read.string(BrokerConfig.MAX_NAME);
                    int partition = read.i32();
                    read.end();
                    var m = metrics(topic, partition);
                    write.i32(config.node()).string(m.role().name()).i64(m.term()).i32(m.leader()).i64(m.commit())
                         .i64(m.applied()).i64(m.lastIndex()).i32(m.recentQuorum() ? 1 : 0).i64(m.elections())
                         .i64(m.grantedVotes()).i64(m.replicated()).i64(m.rpcErrors())
                         .i64(m.acknowledgmentMicros()).i64(m.replicationLag());
                }
                default -> { return error(request.operation(), request.id(), Status.UNKNOWN_OPERATION, "Unknown operation"); }
            }
            return new Frame(request.operation() | RESPONSE, request.id(), write.finish());
        } catch (BrokerException ex) {
            return error(request.operation(), request.id(), ex.status(), ex.getMessage());
        } catch (IOException | RuntimeException ex) {
            LOG.log(System.Logger.Level.WARNING, "Cluster request failed", ex);
            return error(request.operation(), request.id(), Status.INTERNAL_ERROR, "Cluster operation failed");
        }
    }

    private int partitionCount(String topic) throws BrokerException {
        Integer count = config.topics().get(topic);
        if (count == null) throw new BrokerException(Status.TOPIC_NOT_FOUND, "Topic not configured");
        return count;
    }

    RaftGroup group(String topic, int partition) throws BrokerException {
        int max = partitionCount(topic);
        if (partition < 0 || partition >= max) throw new BrokerException(Status.INVALID_PARTITION, "Invalid cluster partition");
        return groups.get(groupIds.get(topic + "/" + partition));
    }

    @Override public synchronized void close() throws IOException {
        if (closing) return;
        closing = true;
        scheduler.close();
        // Allow already admitted RPCs to finish while public requests resolve or time out.
        IOException failure = null;
        List<Closeable> resources = new ArrayList<>();
        if (broker != null) resources.add(broker);
        resources.add(outbound::close);
        if (peers != null) resources.add(peers);
        resources.addAll(groups);
        resources.add(lock);
        for (Closeable resource : resources) {
            try { resource.close(); }
            catch (IOException ex) {
                if (failure == null) failure = ex; else failure.addSuppressed(ex);
            }
        }
        if (failure != null) throw failure;
    }
}
