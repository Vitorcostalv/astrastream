package io.astrastream.broker.client;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.Models.*;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import io.astrastream.storage.api.StoredRecord;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static io.astrastream.broker.protocol.Wire.*;

/** Blocking client; use one connection per independent concurrent caller for parallelism. */
public final class BrokerClient implements Closeable {
    private final Socket socket = new Socket();
    private final DataInputStream input;
    private final int maxFrame;
    private long sequence;

    public BrokerClient(String host, int port) throws IOException {
        this(host, port, 5_000, 20_000, BrokerConfig.DEFAULT_FRAME);
    }

    public BrokerClient(String host, int port, int connectMs, int responseMs, int maxFrame) throws IOException {
        if (port < 1 || port > 65535 || connectMs < 1 || responseMs < 1 || maxFrame < MIN_FRAME ||
            maxFrame > BrokerConfig.MAX_FRAME) throw new IllegalArgumentException("Invalid client limits");
        this.maxFrame = maxFrame;
        try {
            socket.connect(new InetSocketAddress(host, port), connectMs);
            socket.setSoTimeout(responseMs);
            socket.setTcpNoDelay(true);
            input = new DataInputStream(socket.getInputStream());
        } catch (IOException | RuntimeException ex) { closeAfter(ex); throw ex; }
    }

    public synchronized void ping() throws IOException { transact(PING, new Writer(), r -> { r.end(); return null; }); }

    public synchronized TopicInfo createTopic(String name, int partitions) throws IOException {
        return transact(CREATE, new Writer().string(name).i32(partitions), Reader::topic);
    }

    public synchronized List<TopicInfo> listTopics() throws IOException {
        return transact(LIST, new Writer(), r -> {
            int count = r.i32();
            if (count < 0 || count > BrokerConfig.MAX_PARTITIONS) throw new IOException("Invalid topic count");
            var result = new ArrayList<TopicInfo>(count);
            for (int i = 0; i < count; i++) result.add(r.topic());
            return List.copyOf(result);
        });
    }

    public synchronized TopicInfo describeTopic(String name) throws IOException {
        return transact(DESCRIBE, new Writer().string(name), Reader::topic);
    }

    public synchronized Receipt produce(String name, Integer partition, byte[] key, byte[] value) throws IOException {
        Objects.requireNonNull(value, "value");
        if (MIN_FRAME + 14L + name.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + value.length + (key == null ? 0 : key.length) > maxFrame)
            throw new BrokerException(Status.RECORD_TOO_LARGE, "Record exceeds client frame budget");
        var writer = new Writer().string(name).i32(partition == null ? -1 : partition).blobPair(key, value);
        return transact(PRODUCE, writer, r -> new Receipt(r.string(BrokerConfig.MAX_NAME), r.i32(), r.i64(), r.i64()));
    }

    public synchronized Batch fetch(String name, int partition, long offset, int limit, int bytes) throws IOException {
        return transact(FETCH, new Writer().string(name).i32(partition).i64(offset).i32(limit).i32(bytes), r -> {
            long high = r.i64(), next = r.i64();
            int count = r.i32();
            if (count < 0 || count > Math.min(limit, 1024) || high < next || next < offset || next - offset != count)
                throw new IOException("Invalid FETCH response bounds");
            var records = new ArrayList<StoredRecord>(count);
            for (int i = 0; i < count; i++) {
                var record = r.record(maxFrame);
                if (record.offset() != offset + i) throw new IOException("Invalid FETCH record sequence");
                records.add(record);
            }
            return new Batch(high, next, records);
        });
    }

    private interface Response<T> { T parse(Reader reader) throws IOException; }

    private <T> T transact(int op, Writer request, Response<T> response) throws IOException {
        long id = ++sequence;
        byte[] encoded = encode(new Frame(op, id, request.finish()), maxFrame);
        String message;
        Status status;
        try {
            socket.getOutputStream().write(encoded);
            Frame frame = read(input, maxFrame);
            if (frame.operation() != (op | RESPONSE) || frame.id() != id)
                throw new IOException("Mismatched response");
            var reader = new Reader(frame.payload());
            status = Status.byCode(reader.u16());
            if (status == Status.SUCCESS) {
                T result = response.parse(reader);
                reader.end();
                return result;
            }
            message = reader.string(1024);
            reader.end();
        } catch (IOException ex) { closeAfter(ex); throw ex; }
        catch (IllegalArgumentException ex) {
            IOException malformed = new IOException("Invalid response", ex);
            closeAfter(malformed);
            throw malformed;
        }
        throw new BrokerException(status, message);
    }

    private void closeAfter(Exception primary) {
        try { socket.close(); } catch (IOException ex) { primary.addSuppressed(ex); }
    }

    @Override public void close() throws IOException { socket.close(); }
}
