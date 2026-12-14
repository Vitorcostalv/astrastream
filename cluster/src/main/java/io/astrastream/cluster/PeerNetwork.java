package io.astrastream.cluster;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.security.SecureRandom;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

final class PeerNetwork implements Closeable {
    private static final int LIMIT = 32;
    private static final System.Logger LOG = System.getLogger(PeerNetwork.class.getName());
    private final ClusterConfig config;
    private final List<RaftGroup> groups;
    private final byte[] key;
    private final ClusterTrace trace;
    private final int[] partitions;
    private final SecureRandom random = new SecureRandom();
    private final Set<Socket> active = ConcurrentHashMap.newKeySet();
    private final ServerSocket listener = new ServerSocket();
    private final Thread listen;
    private final ThreadPoolExecutor io = new ThreadPoolExecutor(4, 4, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(LIMIT - 4), Thread.ofPlatform().name("astra-peer-rx-", 0).factory());
    private volatile boolean closed;

    PeerNetwork(ClusterConfig config, List<RaftGroup> groups, ClusterTrace trace, int[] partitions) throws IOException {
        this.config = config;
        this.groups = groups;
        this.trace = trace;
        this.partitions = partitions;
        key = config.secret();
        try {
            listener.setReuseAddress(true);
            listener.bind(new InetSocketAddress(config.peerBind(), config.peers().get(config.node()).getPort()), LIMIT);
            listen = Thread.ofPlatform().name("astra-peer-listener").start(this::accept);
        } catch (IOException | RuntimeException ex) {
            io.shutdownNow();
            try { listener.close(); } catch (IOException clean) { ex.addSuppressed(clean); }
            throw ex;
        }
    }

    private void accept() {
        while (!closed) {
            try {
                var socket = listener.accept();
                if (closed) { socket.close(); break; }
                active.add(socket);
                long accepted = trace == ClusterTrace.NONE ? 0 : System.nanoTime();
                try { io.execute(() -> serve(socket, accepted)); }
                catch (RejectedExecutionException ex) { active.remove(socket); socket.close(); }
            } catch (IOException ex) {
                if (!closed) LOG.log(System.Logger.Level.WARNING, "Peer accept stopped", ex);
                break;
            }
        }
    }

    private void serve(Socket socket, long accepted) {
        try (socket) {
            socket.setSoTimeout(config.timing().peerTimeoutMs());
            socket.setTcpNoDelay(true);
            var out = socket.getOutputStream();
            byte[] challenge = new byte[PeerWire.CHALLENGE];
            random.nextBytes(challenge);
            out.write(challenge);
            var message = PeerWire.read(new DataInputStream(socket.getInputStream()), challenge, key);
            if (message.to() != config.node() || !config.peers().containsKey(message.from()) ||
                message.group() >= groups.size() || closed) return;
            long validatedAt = trace == ClusterTrace.NONE ? 0 : System.nanoTime();
            Rpc.Request request = PeerWire.parseRequest(message);
            int g = message.group(), from = message.from();
            var group = groups.get(g);
            Rpc.Reply result;
            if (trace == ClusterTrace.NONE) result = group.receive(from, request);
            else {
                inbound("INBOUND_ACCEPT_TO_FRAME", g, from, socket, request, null, validatedAt - accepted);
                inbound("INBOUND_VALIDATED", g, from, socket, request, null, System.nanoTime() - validatedAt);
                long wait = System.nanoTime();
                synchronized (group) {
                    long took = System.nanoTime();
                    inbound("RECEIVE_LOCK_ACQUIRED", g, from, socket, request, group.metrics(), took - wait);
                    result = group.receive(from, request);
                    inbound(result.success() ? "RECEIVE_ACCEPTED" : "RECEIVE_REJECTED", g, from, socket, request,
                            group.metrics(), System.nanoTime() - took);
                }
            }
            long writing = trace == ClusterTrace.NONE ? 0 : System.nanoTime();
            out.write(PeerWire.reply(message, result, challenge, key));
            if (trace != ClusterTrace.NONE) {
                inbound("INBOUND_RESPONSE_WRITTEN", g, from, socket, request, null, System.nanoTime() - writing);
                inbound("INBOUND_COMPLETED", g, from, socket, request, null, System.nanoTime() - accepted);
            }
        } catch (IOException ex) {
            // Transport failures have no consensus effects; authenticated operations report clock/lag through metrics.
            if (!closed) LOG.log(System.Logger.Level.DEBUG, "Rejected or expired internal connection", ex);
        } finally { active.remove(socket); }
    }

    private void inbound(String stage, int g, int peer, Socket socket, Rpc.Request rpc, RaftGroup.Metrics m, long ns) {
        trace.emit(stage, config.node(), g, partitions[g], peer, 0, rpc, m, ns, socket.getPort());
    }

    private void outbound(String stage, int g, int peer, long seq, Socket socket, Rpc.Request rpc, long since) {
        if (trace != ClusterTrace.NONE)
            trace.emit(stage, config.node(), g, partitions[g], peer, seq, rpc, null, System.nanoTime() - since,
                    socket.getLocalPort());
    }

    Rpc.Reply exchange(int group, int peer, Rpc.Request rpc, long sequence) throws IOException {
        boolean tracing = trace != ClusterTrace.NONE;
        long started = tracing ? System.nanoTime() : 0;
        try (var socket = new Socket()) {
            var address = config.peers().get(peer);
            // Resolve on each connection so a Compose service can restart with a new address.
            socket.connect(new InetSocketAddress(address.getHostString(), address.getPort()), config.timing().peerTimeoutMs());
            outbound("TCP_CONNECTED", group, peer, sequence, socket, rpc, started);
            socket.setSoTimeout(config.timing().peerTimeoutMs());
            socket.setTcpNoDelay(true);
            var in = new DataInputStream(socket.getInputStream());
            byte[] challenge = new byte[PeerWire.CHALLENGE];
            long reading = tracing ? System.nanoTime() : 0;
            in.readFully(challenge);
            outbound("TCP_CHALLENGE_READ", group, peer, sequence, socket, rpc, reading);
            long writing = tracing ? System.nanoTime() : 0;
            socket.getOutputStream().write(PeerWire.request(config.node(), peer, group, rpc, challenge, key));
            outbound("TCP_REQUEST_SENT", group, peer, sequence, socket, rpc, writing);
            long waiting = tracing ? System.nanoTime() : 0;
            var message = PeerWire.read(in, challenge, key);
            outbound("TCP_REPLY_FRAME", group, peer, sequence, socket, rpc, waiting);
            long decode = tracing ? System.nanoTime() : 0;
            Rpc.Reply result = PeerWire.parseReply(message, peer, config.node(), group, rpc);
            outbound("TCP_RESPONSE_RECEIVED", group, peer, sequence, socket, rpc, decode);
            outbound("TCP_EXCHANGE_COMPLETED", group, peer, sequence, socket, rpc, started);
            return result;
        }
    }

    @Override public void close() throws IOException {
        closed = true;
        IOException failure = null;
        try { listener.close(); } catch (IOException ex) { failure = ex; }
        try { listen.join(); }
        catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
        for (Socket socket : active) {
            try { socket.close(); }
            catch (IOException ex) { if (failure == null) failure = ex; else failure.addSuppressed(ex); }
        }
        io.close();
        if (failure != null) throw failure;
    }
}
