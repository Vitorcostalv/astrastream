package io.astrastream.broker.network;

import io.astrastream.broker.protocol.Wire;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.CorruptedFrameException;
import io.netty.util.concurrent.ScheduledFuture;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

final class FrameDecoder extends ByteToMessageDecoder {
    private final int maxLength;
    private final int timeoutMs;
    private ScheduledFuture<?> timeout;

    FrameDecoder(int maxLength, int timeoutMs) {
        this.maxLength = maxLength;
        this.timeoutMs = timeoutMs;
    }

    @Override protected void decode(ChannelHandlerContext ctx, ByteBuf input, List<Object> out) {
        if (input.isReadable() && timeout == null)
            timeout = ctx.executor().schedule(() -> { ctx.close(); }, timeoutMs, TimeUnit.MILLISECONDS);
        if (input.readableBytes() < Integer.BYTES) return;
        int n = input.getInt(input.readerIndex());
        try { Wire.checkedLength(n, maxLength); }
        catch (IOException ex) {
            cancel();
            input.skipBytes(input.readableBytes());
            throw new CorruptedFrameException(ex);
        }
        if (input.readableBytes() - Integer.BYTES < n) return;
        input.skipBytes(Integer.BYTES);
        byte[] body = new byte[n];
        input.readBytes(body);
        out.add(body);
        cancel();
    }

    @Override public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        try { super.channelInactive(ctx); } finally { cancel(); }
    }

    @Override protected void handlerRemoved0(ChannelHandlerContext ctx) { cancel(); }

    private void cancel() {
        if (timeout != null) { timeout.cancel(false); timeout = null; }
    }
}
