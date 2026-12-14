package io.astrastream.storage.exception;

import java.io.IOException;

public final class StoreLockedException extends IOException {
    @java.io.Serial private static final long serialVersionUID = 1L;
    public StoreLockedException(String message) { super(message); }
    public StoreLockedException(String message, Throwable cause) { super(message, cause); }
}
