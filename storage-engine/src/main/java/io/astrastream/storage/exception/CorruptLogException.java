package io.astrastream.storage.exception;

import java.io.IOException;

public final class CorruptLogException extends IOException {
    @java.io.Serial private static final long serialVersionUID = 1L;
    public CorruptLogException(String message) { super(message); }
    public CorruptLogException(String message, Throwable cause) { super(message, cause); }
}
