package io.astrastream.broker.network;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.BrokerCore;
import io.astrastream.broker.protocol.Requests;
import io.astrastream.broker.protocol.Status;
import io.astrastream.broker.protocol.Wire;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.FixedRecvByteBufAllocator;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.timeout.ReadTimeoutHandler;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

public final class BrokerServer implements Closeable {
    public enum State { STARTING, RUNNING, STOPPING, STOPPED }

    private final BrokerConfig config;
    private final EventLoopGroup accept = new NioEventLoopGroup(1);
    private final EventLoopGroup io = new NioEventLoopGroup(2);
    private final DefaultChannelGroup children = new DefaultChannelGroup(io.next(), true);
    private final ThreadPoolExecutor workers;
    private final Semaphore connections;
    private final Closeable backend;
    private final UnaryOperator<Wire.Frame> dispatch;
    private final Channel listener;
    private volatile State state = State.STARTING;

    public static BrokerServer start(BrokerConfig config) throws IOException {
        return new BrokerServer(config, UnaryOperator.identity());
    }

    /** Reuse the public TCP transport with an explicitly owned external request service. */
    public static BrokerServer startService(BrokerConfig config, UnaryOperator<Wire.Frame> service) throws IOException {
        return new BrokerServer(config, UnaryOperator.identity(), Objects.requireNonNull(service, "service"));
    }

    // Response observer for deterministic lifecycle tests; never changes production behavior.
    BrokerServer(BrokerConfig config, UnaryOperator<Wire.Frame> observe) throws IOException {
        this(config, observe, null);
    }

    private BrokerServer(BrokerConfig config, UnaryOperator<Wire.Frame> observe,
                         UnaryOperator<Wire.Frame> external) throws IOException {
        this.config = Objects.requireNonNull(config, "config");
        connections = new Semaphore(config.maxConnections());
        workers = new ThreadPoolExecutor(config.workers(), config.workers(), 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()),
                Thread.ofPlatform().name("astrastream-storage-", 0).factory());
        BrokerCore opened = null;
        try {
            if (external == null) {
                opened = BrokerCore.open(config);
                var service = new Requests(opened, config);
                dispatch = frame -> observe.apply(service.handle(frame));
            } else {
                dispatch = external;
            }
            backend = opened;
            var bound = new ServerBootstrap().group(accept, io).channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, config.maxConnections())
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.RCVBUF_ALLOCATOR, new FixedRecvByteBufAllocator(16 * 1024))
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override protected void initChannel(SocketChannel ch) {
                            children.add(ch);
                            ch.pipeline().addLast(new ReadTimeoutHandler(config.idleTimeoutMs(), TimeUnit.MILLISECONDS),
                                    new FrameDecoder(config.maxFrameBytes(), config.requestTimeoutMs()), new Connection());
                        }
                    }).bind(config.host(), config.port()).awaitUninterruptibly();
            if (!bound.isSuccess()) throw new IOException("Could not bind broker listener", bound.cause());
            listener = bound.channel();
            state = State.RUNNING;
        } catch (IOException | RuntimeException ex) {
            stopThreads();
            if (opened != null) {
                try { opened.close(); } catch (IOException cleanup) { ex.addSuppressed(cleanup); }
            }
            state = State.STOPPED;
            throw ex;
        }
    }

    public State state() { return state; }
    public int port() { return ((InetSocketAddress) listener.localAddress()).getPort(); }
    public int activeConnections() { return config.maxConnections() - connections.availablePermits(); }
    int queuedRequests() { return workers.getQueue().size(); }

    @Override public synchronized void close() throws IOException {
        if (state == State.STOPPED) return;
        state = State.STOPPING;
        listener.close().syncUninterruptibly();
        try {
            stopThreads();
            if (backend != null) backend.close();
        } finally { state = State.STOPPED; }
    }

    private void stopThreads() {
        workers.shutdown();
        boolean interrupted = false;
        try {
            while (true) {
                try { if (workers.awaitTermination(1, TimeUnit.DAYS)) break; }
                catch (InterruptedException ex) { interrupted = true; }
            }
            children.close().awaitUninterruptibly();
            accept.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
            io.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
        } finally { if (interrupted) Thread.currentThread().interrupt(); }
    }

    private final class Connection extends SimpleChannelInboundHandler<byte[]> {
        private static final int MAX_PIPELINED = 16;
        private final ArrayDeque<byte[]> pending = new ArrayDeque<>();
        private long pendingBytes;
        private boolean busy;
        private boolean admitted;

        @Override public void channelActive(ChannelHandlerContext ctx) {
            admitted = state == State.RUNNING && connections.tryAcquire();
            if (!admitted) ctx.close();
            else ctx.fireChannelActive();
        }

        @Override public void channelInactive(ChannelHandlerContext ctx) {
            pending.clear();
            pendingBytes = 0;
            if (admitted) { admitted = false; connections.release(); }
            ctx.fireChannelInactive();
        }

        @Override protected void channelRead0(ChannelHandlerContext ctx, byte[] frame) {
            if (!admitted || !ctx.channel().isActive()) return;
            if (pending.size() >= MAX_PIPELINED || pendingBytes + frame.length > config.maxFrameBytes()) {
                ctx.close();
                return;
            }
            pending.add(frame);
            pendingBytes += frame.length;
            next(ctx);
        }

        private void next(ChannelHandlerContext ctx) {
            if (busy || !ctx.channel().isActive()) return;
            byte[] body = pending.poll();
            if (body == null) {
                if (state == State.RUNNING) ctx.channel().config().setAutoRead(true);
                else ctx.close();
                return;
            }
            pendingBytes -= body.length;
            busy = true;
            ctx.channel().config().setAutoRead(false);
            var deadline = ctx.executor().schedule(() -> { ctx.close(); }, config.requestTimeoutMs(), TimeUnit.MILLISECONDS);
            try {
                if (state != State.RUNNING) throw new RejectedExecutionException();
                workers.execute(() -> {
                    Wire.Frame response;
                    boolean close = false;
                    try { response = dispatch.apply(Wire.decode(body, config.maxFrameBytes())); }
                    catch (Wire.FrameError ex) {
                        response = Wire.error(ex.operation, ex.id, ex.status, ex.getMessage());
                        close = ex.status == Status.CORRUPT_FRAME;
                    } catch (IOException | RuntimeException ex) {
                        response = unverifiedError(body, Status.INTERNAL_ERROR);
                        close = true;
                    }
                    final boolean closeAfter = close;
                    try {
                        byte[] bytes = Wire.encode(response, config.maxFrameBytes());
                        ctx.executor().execute(() -> finish(ctx, bytes, closeAfter, deadline));
                    } catch (IOException | RejectedExecutionException ex) { ctx.close(); }
                });
            } catch (RejectedExecutionException ex) {
                try {
                    Status reason = state == State.RUNNING ? Status.OVERLOADED : Status.BROKER_UNAVAILABLE;
                    finish(ctx, Wire.encode(unverifiedError(body, reason), config.maxFrameBytes()), false, deadline);
                } catch (IOException failure) { ctx.close(); }
            }
        }

        private void finish(ChannelHandlerContext ctx, byte[] bytes, boolean close,
                            io.netty.util.concurrent.ScheduledFuture<?> deadline) {
            if (!ctx.channel().isActive()) { deadline.cancel(false); return; }
            ctx.writeAndFlush(Unpooled.wrappedBuffer(bytes)).addListener(future -> {
                deadline.cancel(false);
                if (close || !future.isSuccess()) ctx.close();
                else { busy = false; next(ctx); }
            });
        }

        @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) { ctx.close(); }
    }

    private static Wire.Frame unverifiedError(byte[] body, Status reason) {
        var buffer = ByteBuffer.wrap(body);
        return Wire.error(Byte.toUnsignedInt(buffer.get(5)), buffer.getLong(8), reason, reason.name());
    }
}
