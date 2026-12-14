package io.astrastream.broker.protocol;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.BrokerCore;
import java.io.IOException;

import static io.astrastream.broker.protocol.Wire.*;

public final class Requests {
    private static final System.Logger LOG = System.getLogger(Requests.class.getName());
    private final BrokerCore core;
    private final BrokerConfig config;

    public Requests(BrokerCore core, BrokerConfig config) {
        this.core = core;
        this.config = config;
    }

    public Frame handle(Frame request) {
        var read = new Reader(request.payload());
        var write = new Writer().u16(Status.SUCCESS.ordinal());
        try {
            switch (request.operation()) {
                case PING -> { read.end(); core.ping(); }
                case CREATE -> {
                    String name = read.string(65535);
                    int count = read.i32();
                    read.end();
                    write.topic(core.create(name, count));
                }
                case LIST -> {
                    read.end();
                    var topics = core.list();
                    write.i32(topics.size());
                    topics.forEach(write::topic);
                }
                case DESCRIBE -> {
                    String name = read.string(65535);
                    read.end();
                    write.topic(core.describe(name));
                }
                case PRODUCE -> {
                    String name = read.string(65535);
                    int partition = read.i32();
                    var data = read.blobs(config.maxRecordBytes() - 44);
                    read.end();
                    var result = core.produce(name, partition, data.key(), data.value());
                    write.string(result.topic()).i32(result.partition()).i64(result.offset()).i64(result.timestampMillis());
                }
                case FETCH -> {
                    String name = read.string(65535);
                    int partition = read.i32();
                    long offset = read.i64();
                    int limit = read.i32(), bytes = read.i32();
                    read.end();
                    var batch = core.fetch(name, partition, offset, limit, bytes);
                    write.i64(batch.highWatermark()).i64(batch.nextOffset()).i32(batch.records().size());
                    batch.records().forEach(write::record);
                }
                default -> { return error(request.operation(), request.id(), Status.UNKNOWN_OPERATION, "Unknown operation"); }
            }
            return new Frame(request.operation() | RESPONSE, request.id(), write.finish());
        } catch (BrokerException ex) {
            return error(request.operation(), request.id(), ex.status(), ex.getMessage());
        } catch (IOException | RuntimeException ex) {
            LOG.log(System.Logger.Level.WARNING, "Broker request failed", ex);
            return error(request.operation(), request.id(), Status.INTERNAL_ERROR, "Broker operation failed");
        }
    }
}
