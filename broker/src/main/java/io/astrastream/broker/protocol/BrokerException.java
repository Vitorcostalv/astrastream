package io.astrastream.broker.protocol;

import java.io.IOException;

public final class BrokerException extends IOException {
    @java.io.Serial private static final long serialVersionUID = 1L;
    private final Status status;

    public BrokerException(Status status, String message) {
        super(message);
        this.status = status;
    }

    public Status status() { return status; }
}
