package io.astrastream.cluster;

import java.time.Instant;

/** Package-private diagnostic hook. No wire, timer, or storage changes; normal startup uses NONE. */
@FunctionalInterface
interface ClusterTrace {
    ClusterTrace NONE = event -> { };
    record Point(Instant utc, long nano, int node, int group, int partition, int peer, long sequence,
                 long term, String role, String op, long previous, long lastSent,
                 String stage, long durationNs, int sourcePort, String thread) { }

    void record(Point event);
    default void checkpoint(int group, RaftGroup.Checkpoint stage, long index) { }

    default void emit(String stage, int node, int group, int partition, int peer, long seq, Rpc.Request request,
                      RaftGroup.Metrics local, long elapsed, int sourcePort) {
        if (this == NONE) return;
        var append = request instanceof Rpc.Append a ? a : null;
        long term = local != null ? local.term() : append != null ? append.term()
                : request instanceof Rpc.Vote v ? v.term() : -1;
        String op = append == null ? request instanceof Rpc.Vote ? "VOTE" : request == null ? "-" : "STATUS"
                : append.announcement() ? "ANNOUNCE" : append.entries().isEmpty() ? "HEARTBEAT" : "APPEND";
        record(new Point(Instant.now(), System.nanoTime(), node, group, partition, peer, seq, term,
                local != null ? local.role().name() : "-", op, append == null ? -1 : append.previous(),
                append == null ? -1 : append.previous() + append.entries().size(), stage, elapsed, sourcePort,
                Thread.currentThread().getName()));
    }
}
