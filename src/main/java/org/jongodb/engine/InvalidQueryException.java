package org.jongodb.engine;

/** A query filter the server rejects while parsing, carrying the server's error code. */
public final class InvalidQueryException extends IllegalArgumentException {
    private final int code;
    private final String codeName;

    private InvalidQueryException(final int code, final String codeName, final String message) {
        super(message);
        this.code = code;
        this.codeName = codeName;
    }

    static InvalidQueryException badValue(final String message) {
        return new InvalidQueryException(2, "BadValue", message);
    }

    static InvalidQueryException failedToParse(final String message) {
        return new InvalidQueryException(9, "FailedToParse", message);
    }

    static InvalidQueryException typeMismatch(final String message) {
        return new InvalidQueryException(14, "TypeMismatch", message);
    }

    static InvalidQueryException location(final int code, final String message) {
        return new InvalidQueryException(code, "Location" + code, message);
    }

    public int code() {
        return code;
    }

    public String codeName() {
        return codeName;
    }
}
