package io.astrastream.storage.api;

import java.util.Objects;

public record StoredRecord(long offset, long timestampMillis, byte[] key, byte[] value) {
    public StoredRecord {
        key = key == null ? null : key.clone();
        value = Objects.requireNonNull(value, "value").clone();
    }

    @Override public byte[] key() { return key == null ? null : key.clone(); }
    @Override public byte[] value() { return value.clone(); }
}
