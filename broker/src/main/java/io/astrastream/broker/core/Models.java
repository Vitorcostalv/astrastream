package io.astrastream.broker.core;

import io.astrastream.storage.api.StoredRecord;
import java.util.List;

public final class Models {
    private Models() { }
    public record TopicInfo(String name, int partitions, long createdAtMillis) { }
    public record Receipt(String topic, int partition, long offset, long timestampMillis) { }
    public record Batch(long highWatermark, long nextOffset, List<StoredRecord> records) {
        public Batch { records = List.copyOf(records); }
    }
}
