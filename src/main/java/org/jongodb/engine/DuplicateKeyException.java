package org.jongodb.engine;

import org.bson.Document;

/**
 * Thrown when a write violates a unique index.
 */
public final class DuplicateKeyException extends RuntimeException {
    private final transient Document keyPattern;
    private final transient Document keyValue;

    DuplicateKeyException(final String message, final Document keyPattern, final Document keyValue) {
        super(message);
        this.keyPattern = keyPattern;
        this.keyValue = keyValue;
    }

    public Document keyPattern() {
        return keyPattern;
    }

    public Document keyValue() {
        return keyValue;
    }
}
