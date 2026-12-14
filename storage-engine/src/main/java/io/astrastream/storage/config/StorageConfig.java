package io.astrastream.storage.config;

import java.nio.file.Path;
import io.astrastream.storage.codec.RecordCodec;
import java.util.Objects;

public record StorageConfig(Path directory, long maxSegmentBytes, int maxRecordBytes,
                            int indexInterval, SyncPolicy syncPolicy, boolean createDirectory) {
    /** Cap allocations even if a corrupt log claims a very large valid-length record. */
    public static final int RECORD_LIMIT = 64 * 1024 * 1024;

    public StorageConfig {
        directory = Objects.requireNonNull(directory, "directory").toAbsolutePath().normalize();
        Objects.requireNonNull(syncPolicy, "syncPolicy");
        if (maxRecordBytes < RecordCodec.OVERHEAD || maxRecordBytes > RECORD_LIMIT ||
                maxSegmentBytes < maxRecordBytes || indexInterval < 1) {
            throw new IllegalArgumentException("Require 44 <= record bytes <= 64 MiB, segment >= record, interval >= 1");
        }
    }

    public static StorageConfig defaults(Path directory) {
        return new StorageConfig(directory, 64L * 1024 * 1024, 4 * 1024 * 1024, 128, SyncPolicy.ALWAYS, true);
    }
}
