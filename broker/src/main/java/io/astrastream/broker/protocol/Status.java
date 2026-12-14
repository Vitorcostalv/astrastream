package io.astrastream.broker.protocol;

public enum Status {
    SUCCESS, INVALID_REQUEST, UNSUPPORTED_VERSION, UNKNOWN_OPERATION, TOPIC_NOT_FOUND,
    TOPIC_ALREADY_EXISTS, INVALID_TOPIC, INVALID_PARTITION, OFFSET_OUT_OF_RANGE,
    RECORD_TOO_LARGE, FETCH_LIMIT_TOO_SMALL, CORRUPT_FRAME, BROKER_UNAVAILABLE,
    OVERLOADED, INTERNAL_ERROR, NOT_LEADER, QUORUM_UNAVAILABLE;

    public static Status byCode(int code) {
        if (code < 0 || code >= values().length) throw new IllegalArgumentException("Unknown status");
        return values()[code];
    }
}
