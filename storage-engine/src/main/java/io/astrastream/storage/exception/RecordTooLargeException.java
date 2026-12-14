package io.astrastream.storage.exception;

public final class RecordTooLargeException extends IllegalArgumentException {
    @java.io.Serial private static final long serialVersionUID = 1L;
    public RecordTooLargeException(long size, long limit) {
        super("Encoded record size " + size + " exceeds limit " + limit);
    }
}
