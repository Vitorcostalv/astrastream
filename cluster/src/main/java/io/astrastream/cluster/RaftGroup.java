package io.astrastream.cluster;

import io.astrastream.broker.core.Models.Batch;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;

final class RaftGroup implements Closeable {
    enum Role { FOLLOWER, CANDIDATE, LEADER }
    record Metrics(Role role, long term, int leader, long commit, long applied, long lastIndex,
                   boolean recentQuorum, long elections, long grantedVotes, long replicated, long rpcErrors,
                   long acknowledgmentMicros, long replicationLag) { }
    enum Checkpoint { LOCAL_DURABLE, QUORUM_BEFORE_COMMIT, COMMIT_DURABLE, PROJECTION_DURABLE }
    @FunctionalInterface interface Observer { void reached(Checkpoint stage, long index); }
    private final Observer observer;
    record Ticket(long term, long index) { }
    private static final System.Logger LOG = System.getLogger(RaftGroup.class.getName());
    private static final int MAX_PENDING = 256, MAX_BATCH = 16, RPC_DATA = 2 << 20;

    private final int node;
    private final ClusterConfig.Timing timing;
    private final RaftDisk disk;
    private final Projection projection;
    // Only awaiting producers retain an offset result; committed history lives on disk.
    private static final class Pending { long offset = Long.MIN_VALUE; }
    private final Map<Long, Pending> waiting = new HashMap<>();
    private final Set<Integer> votes = new HashSet<>();
    private final long[] next = new long[4], match = new long[4], lastPeerAck = new long[4];
    private Role role = Role.FOLLOWER;
    private int leader;
    private long deadline, applied, electionCount, voteCount, replicated, errors, latency;
    private boolean closed;
    private IOException failure;

    RaftGroup(int node, ClusterConfig.Timing timing, Path dir) throws IOException {
        this(node, timing, dir, (stage, index) -> { });
    }

    RaftGroup(int node, ClusterConfig.Timing timing, Path dir, Observer observer) throws IOException {
        this.observer = observer;
        this.node = node;
        this.timing = timing;
        disk = new RaftDisk(dir);
        Projection opened = null;
        try {
            opened = new Projection(dir.resolve("events"));
            projection = opened;
            for (long i = 1; i <= disk.size(); i++) Projection.validate(disk.read(i).command());
            apply();
            projection.verifyNoUncommittedTail();
            resetTimer();
        } catch (IOException | RuntimeException ex) {
            if (opened != null) try { opened.close(); } catch (IOException clean) { ex.addSuppressed(clean); }
            try { disk.close(); } catch (IOException clean) { ex.addSuppressed(clean); }
            throw ex;
        }
    }

    synchronized void tick() {
        if (closed || failure != null || role == Role.LEADER || System.nanoTime() - deadline < 0) return;
        try {
            save(Math.addExact(term(), 1), node, commit());
            role = Role.CANDIDATE;
            leader = 0;
            votes.clear();
            votes.add(node);
            electionCount++;
            resetTimer();
            notifyAll();
        } catch (IOException | ArithmeticException ex) { fail(ex); }
    }

    synchronized Rpc.Request request(int peer) {
        if (closed || failure != null) return null;
        if (role == Role.CANDIDATE) {
            return votes.contains(peer) ? null : new Rpc.Vote(term(), disk.size(), disk.term(disk.size()));
        }
        if (role != Role.LEADER) return null;
        try {
            long previous = next[peer] - 1;
            List<RaftDisk.Entry> entries = new ArrayList<>();
            int budget = RPC_DATA;
            for (long at = next[peer]; at <= disk.size() && entries.size() < MAX_BATCH; at++) {
                var entry = disk.read(at);
                int bytes = entry.command().length + 12;
                if (bytes > budget) break;
                budget -= bytes;
                entries.add(entry);
            }
            // Heartbeat is an empty AppendEntries; tick frequency determines its upper interval.
            return new Rpc.Append(term(), previous, disk.term(previous), commit(), entries, lastPeerAck[peer] == 0);
        } catch (IOException ex) { fail(ex); return null; }
    }

    synchronized Rpc.Reply receive(int sender, Rpc.Request query) throws IOException {
        check();
        if (query instanceof Rpc.StatusRequest) return new Rpc.Reply(term(), true, commit(), leader);
        try {
            return switch (query) {
                case Rpc.Vote vote -> vote(sender, vote);
                case Rpc.Append append -> append(sender, append);
                case Rpc.StatusRequest unused -> throw new AssertionError();
            };
        } catch (IOException ex) { fail(ex); throw ex; }
    }

    private Rpc.Reply vote(int candidate, Rpc.Vote vote) throws IOException {
        if (vote.term() < term()) return reject(0);
        higher(vote.term());
        long last = disk.size(), lastTerm = disk.term(last);
        boolean upToDate = vote.lastTerm() > lastTerm || vote.lastTerm() == lastTerm && vote.lastIndex() >= last;
        int selected = disk.state().vote();
        boolean grant = upToDate && (selected == 0 || selected == candidate);
        if (grant) {
            if (selected == 0) { save(term(), candidate, commit()); voteCount++; }
            resetTimer();
        }
        return new Rpc.Reply(term(), grant, 0, 0);
    }

    private Rpc.Reply append(int sender, Rpc.Append append) throws IOException {
        if (append.term() < term()) return reject(disk.size() + 1);
        higher(append.term());
        role = Role.FOLLOWER;
        leader = sender;
        resetTimer();
        notifyAll();

        long previous = append.previous();
        if (previous > disk.size()) return reject(disk.size() + 1);
        if (disk.term(previous) != append.previousTerm()) {
            long at = previous;
            long conflictTerm = disk.term(at);
            while (at > 1 && disk.term(at - 1) == conflictTerm) at--;
            return reject(Math.max(1, at));
        }
        long at = previous;
        for (var incoming : append.entries()) {
            at++;
            if (at <= disk.size()) {
                if (disk.term(at) == incoming.term()) {
                    if (!disk.read(at).same(incoming)) throw new IOException("Same term/index with different payload");
                    continue;
                }
                disk.truncateFrom(at);
            }
            disk.append(incoming);
            replicated++;
        }
        long confirmed = Math.min(append.commit(), at);
        if (confirmed > commit()) commit(confirmed);
        return new Rpc.Reply(term(), true, at, 0);
    }

    synchronized void reply(int peer, Rpc.Request request, Rpc.Reply reply, long durationNanos) {
        if (closed || failure != null) return;
        try {
            higher(reply.term());
            if (reply.term() != term()) return;
            if (request instanceof Rpc.Vote vote && vote.term() == term() && role == Role.CANDIDATE) {
                if (reply.success() && votes.add(peer)) {
                    voteCount++;
                    if (votes.size() >= ClusterConfig.QUORUM) becomeLeader();
                }
            } else if (request instanceof Rpc.Append append && append.term() == term() && role == Role.LEADER) {
                if (reply.success()) {
                    long accepted = append.previous() + append.entries().size();
                    if (reply.match() != accepted) return;
                    lastPeerAck[peer] = System.nanoTime();
                    latency = TimeUnit.NANOSECONDS.toMicros(durationNanos);
                    match[peer] = Math.max(match[peer], accepted);
                    next[peer] = match[peer] + 1;
                    advance();
                } else {
                    next[peer] = Math.max(match[peer] + 1, Math.max(1, Math.min(next[peer] - 1, reply.conflict())));
                }
            }
        } catch (IOException ex) { fail(ex); }
    }

    synchronized void rpcFailed() { errors++; }

    private void becomeLeader() throws IOException {
        role = Role.LEADER;
        leader = node;
        for (int peer = 1; peer <= 3; peer++) {
            next[peer] = disk.size() + 1;
            match[peer] = 0;
            lastPeerAck[peer] = 0;
        }
        disk.append(new RaftDisk.Entry(term(), Projection.NOOP));
        notifyAll();
    }

    private void advance() throws IOException {
        long possible = 0;
        for (int peer = 1; peer <= 3; peer++) if (peer != node) possible = Math.max(possible, match[peer]);
        // For three members leader + one durable follower is a majority.
        if (possible > commit() && disk.term(possible) == term()) {
            observer.reached(Checkpoint.QUORUM_BEFORE_COMMIT, possible);
            commit(possible);
        }
    }

    private void commit(long index) throws IOException {
        save(term(), disk.state().vote(), index);
        observer.reached(Checkpoint.COMMIT_DURABLE, index);
        apply();
        notifyAll();
    }

    private void apply() throws IOException {
        while (applied < commit()) {
            long index = applied + 1;
            long offset = projection.apply(disk.read(index).command());
            observer.reached(Checkpoint.PROJECTION_DURABLE, index);
            Pending pending = waiting.get(index);
            if (pending != null) pending.offset = offset;
            applied = index;
        }
    }

    synchronized long propose(byte[] command) throws IOException {
        checkLeader();
        if (disk.size() - commit() >= MAX_PENDING)
            throw new BrokerException(Status.QUORUM_UNAVAILABLE, "Pending quorum limit reached; outcome of previous requests may be unknown");
        Ticket ticket;
        try { ticket = new Ticket(term(), disk.append(new RaftDisk.Entry(term(), command))); }
        catch (IOException ex) { fail(ex); throw ex; }
        observer.reached(Checkpoint.LOCAL_DURABLE, ticket.index());
        Pending pending = new Pending();
        waiting.put(ticket.index(), pending);
        try {
            long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timing.clientTimeoutMs());
            while (true) {
                check();
                if (role != Role.LEADER || term() != ticket.term()) throw notLeader();
                long offset = pending.offset;
                if (offset != Long.MIN_VALUE) return offset;
                long left = until - System.nanoTime();
                if (left <= 0) throw new BrokerException(Status.QUORUM_UNAVAILABLE, "No quorum before deadline; write outcome may be unknown");
                try { TimeUnit.NANOSECONDS.timedWait(this, left); }
                catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Quorum wait interrupted", ex);
                }
            }
        } finally { waiting.remove(ticket.index(), pending); }
    }

    synchronized Batch fetch(boolean consistent, long offset, int maxRecords, int maxBytes) throws IOException {
        check();
        if (consistent) {
            long startedTerm = term();
            propose(Projection.NOOP);
            if (role != Role.LEADER || term() != startedTerm) throw notLeader();
        }
        return projection.fetch(offset, maxRecords, maxBytes);
    }

    synchronized Metrics metrics() {
        long now = System.nanoTime();
        boolean quorum = false;
        long lag = 0;
        if (role == Role.LEADER && failure == null && !closed) {
            for (int peer = 1; peer <= 3; peer++) if (peer != node) {
                quorum |= lastPeerAck[peer] != 0 &&
                    now - lastPeerAck[peer] < TimeUnit.MILLISECONDS.toNanos(timing.electionMinMs());
                lag = Math.max(lag, disk.size() - match[peer]);
            }
        }
        return new Metrics(role, term(), leader, commit(), applied, disk.size(), quorum,
                electionCount, voteCount, replicated, errors, latency, lag);
    }

    private Rpc.Reply reject(long conflict) { return new Rpc.Reply(term(), false, 0, conflict); }
    private long term() { return disk.state().term(); }
    private long commit() { return disk.state().commit(); }

    private void higher(long term) throws IOException {
        if (term > term()) {
            save(term, 0, commit());
            role = Role.FOLLOWER;
            leader = 0;
            votes.clear();
            resetTimer();
            notifyAll();
        }
    }

    private void save(long current, int vote, long commit) throws IOException {
        disk.save(new RaftDisk.State(current, vote, commit));
    }

    private void resetTimer() {
        deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ThreadLocalRandom.current()
                .nextInt(timing.electionMinMs(), timing.electionMaxMs() + 1));
    }

    private void checkLeader() throws IOException {
        check();
        if (role != Role.LEADER) throw notLeader();
    }

    private BrokerException notLeader() {
        return new BrokerException(Status.NOT_LEADER, leader == 0 ? "leader=unknown" : "leader=" + leader);
    }

    private void check() throws IOException {
        if (closed || failure != null) throw new BrokerException(Status.BROKER_UNAVAILABLE, "Raft group unavailable");
    }

    private void fail(Exception ex) {
        failure = new IOException("Raft group halted", ex);
        role = Role.FOLLOWER;
        leader = 0;
        notifyAll();
        LOG.log(System.Logger.Level.ERROR, "Raft group halted", ex);
    }

    @Override public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        notifyAll();
        try (disk; projection) { /* both handles are closed even if one throws */ }
    }
}
