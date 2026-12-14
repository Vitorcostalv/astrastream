package io.astrastream.storage.api;

import io.astrastream.storage.config.StorageConfig;
import io.astrastream.storage.core.SegmentedLog;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

public interface StorageEngine extends AutoCloseable {
    static StorageEngine open(StorageConfig config) throws IOException { return SegmentedLog.open(config); }

    /** Adds a record at the next offset. Null key is allowed; null value is not. */
    long append(byte[] key, byte[] value) throws IOException;

    Optional<StoredRecord> read(long offset) throws IOException;

    /** First offset is inclusive. Batch length must be 0 to 10,000. */
    List<StoredRecord> readFrom(long offset, int limit) throws IOException;

    void force() throws IOException;

    @Override void close() throws IOException;
}
