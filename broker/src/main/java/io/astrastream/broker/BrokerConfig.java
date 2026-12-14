package io.astrastream.broker;

import java.nio.file.Path;
import java.util.Objects;

public record BrokerConfig(String host, int port, Path directory, int maxFrameBytes,
                           int maxRecordBytes, long maxSegmentBytes, int indexInterval,
                           int workers, int queueCapacity, int maxConnections,
                           int idleTimeoutMs, int requestTimeoutMs, int maxFetchRecords, int maxFetchBytes) {
    public static final int DEFAULT_FRAME = 8 * 1024 * 1024;
    public static final int MAX_FRAME = 16 * 1024 * 1024;
    public static final int MAX_PARTITIONS = 128;
    public static final int MAX_TOPIC_PARTITIONS = 64;
    public static final int MAX_NAME = 249;

    public BrokerConfig {
        Objects.requireNonNull(host, "host");
        directory = Objects.requireNonNull(directory, "directory").toAbsolutePath().normalize();
        if (host.isBlank() || port < 0 || port > 65535 || maxFrameBytes < 64 * 1024 || maxFrameBytes > MAX_FRAME ||
            maxRecordBytes < 44 || maxRecordBytes > maxFrameBytes - 512 || maxSegmentBytes < maxRecordBytes ||
            indexInterval < 1 || workers < 1 || workers > 32 || queueCapacity < 1 || queueCapacity > 128 ||
            maxConnections < 1 || maxConnections > 128 || idleTimeoutMs < 1 || requestTimeoutMs < 1 ||
            maxFetchRecords < 1 || maxFetchRecords > 1024 || maxFetchBytes < 1 || maxFetchBytes > maxFrameBytes - 512)
            throw new IllegalArgumentException("Invalid broker configuration");
    }

    public static BrokerConfig defaults(Path directory) {
        return new BrokerConfig("127.0.0.1", 9092, directory, DEFAULT_FRAME, 4 << 20, 64L << 20,
                128, 4, 16, 32, 30_000, 15_000, 256, 4 << 20);
    }

    public BrokerConfig bind(String address, int listenPort) {
        return new BrokerConfig(address, listenPort, directory, maxFrameBytes, maxRecordBytes,
                maxSegmentBytes, indexInterval, workers, queueCapacity, maxConnections,
                idleTimeoutMs, requestTimeoutMs, maxFetchRecords, maxFetchBytes);
    }
}
