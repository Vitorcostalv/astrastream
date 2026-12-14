package io.astrastream.cluster;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.Models.Batch;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import io.astrastream.storage.api.StoredRecord;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;

import static io.astrastream.broker.protocol.Wire.*;

/** Cluster-only diagnostic and explicitly stale local fetch helpers. */
public final class ClusterClient {
    private final String host;
    private final int port;

    public record GroupStatus(int node, String role, long term, int leader, long commit, long applied, long lastIndex,
                              boolean recentQuorum, long elections, long votes, long replicated, long rpcErrors,
                              long ackMicros, long replicationLag) { }

    public ClusterClient(String host, int port) { this.host = host; this.port = port; }

    public Batch fetchLocal(String topic, int partition, long offset, int maxRecords, int maxBytes) throws IOException {
        var reader = call(ClusterNode.FETCH_LOCAL, new Writer().string(topic).i32(partition)
                .i64(offset).i32(maxRecords).i32(maxBytes));
        long high = reader.i64(), next = reader.i64();
        int count = reader.i32();
        if (count < 0 || count > 256 || count > maxRecords || high < next || next - offset != count)
            throw new IOException("Malformed local fetch");
        var rows = new ArrayList<StoredRecord>(count);
        for (int i = 0; i < count; i++) {
            var row = reader.record(ClusterConfig.MAX_EVENT_BYTES);
            if (row.offset() != offset + i) throw new IOException("Malformed offset sequence");
            rows.add(row);
        }
        reader.end();
        return new Batch(high, next, rows);
    }

    public GroupStatus status(String topic, int partition) throws IOException {
        var r = call(ClusterNode.GROUP_STATUS, new Writer().string(topic).i32(partition));
        var m = new GroupStatus(r.i32(), r.string(16), r.i64(), r.i32(), r.i64(), r.i64(), r.i64(),
                r.i32() == 1, r.i64(), r.i64(), r.i64(), r.i64(), r.i64(), r.i64());
        r.end();
        return m;
    }

    private Reader call(int op, Writer payload) throws IOException {
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 2000);
            socket.setSoTimeout(4000);
            socket.getOutputStream().write(encode(new Frame(op, 1, payload.finish()), BrokerConfig.DEFAULT_FRAME));
            Frame result = read(new DataInputStream(socket.getInputStream()), BrokerConfig.DEFAULT_FRAME);
            if (result.id() != 1 || result.operation() != (op | RESPONSE)) throw new IOException("Unexpected cluster response");
            var reader = new Reader(result.payload());
            Status status = Status.byCode(reader.u16());
            if (status != Status.SUCCESS) {
                String message = reader.string(1024);
                reader.end();
                throw new BrokerException(status, message);
            }
            return reader;
        } catch (IllegalArgumentException ex) { throw new IOException("Invalid cluster response", ex); }
    }
}
