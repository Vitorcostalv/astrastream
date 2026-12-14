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
    private final SecureRandom random = new SecureRandom();
    private final Set<Socket> active = ConcurrentHashMap.newKeySet();
    private final ServerSocket listener = new ServerSocket();
    private final Thread listen;
    private final ThreadPoolExecutor io = new ThreadPoolExecutor(4, 4, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(LIMIT - 4), Thread.ofPlatform().name("astra-peer-rx-", 0).factory());
    private volatile boolean closed;

    PeerNetwork(ClusterConfig config, List<RaftGroup> groups) throws IOException {
        this.config = config;
        this.groups = groups;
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
                try { io.execute(() -> serve(socket)); }
                catch (RejectedExecutionException ex) { active.remove(socket); socket.close(); }
            } catch (IOException ex) {
                if (!closed) LOG.log(System.Logger.Level.WARNING, "Peer accept stopped", ex);
                break;
            }
        }
    }

    private void serve(Socket socket) {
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
            Rpc.Request request = PeerWire.parseRequest(message);
            Rpc.Reply result = groups.get(message.group()).receive(message.from(), request);
            out.write(PeerWire.reply(message, result, challenge, key));
        } catch (IOException ex) {
            // Transport failures have no consensus effects; authenticated operations report clock/lag through metrics.
            if (!closed) LOG.log(System.Logger.Level.DEBUG, "Rejected or expired internal connection", ex);
        } finally { active.remove(socket); }
    }

    Rpc.Reply exchange(int group, int peer, Rpc.Request rpc) throws IOException {
        try (var socket = new Socket()) {
            var address = config.peers().get(peer);
            // Resolve on each connection so a Compose service can restart with a new address.
            socket.connect(new InetSocketAddress(address.getHostString(), address.getPort()), config.timing().peerTimeoutMs());
            socket.setSoTimeout(config.timing().peerTimeoutMs());
            socket.setTcpNoDelay(true);
            var in = new DataInputStream(socket.getInputStream());
            byte[] challenge = new byte[PeerWire.CHALLENGE];
            in.readFully(challenge);
            socket.getOutputStream().write(PeerWire.request(config.node(), peer, group, rpc, challenge, key));
            return PeerWire.parseReply(PeerWire.read(in, challenge, key), peer, config.node(), group, rpc);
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
