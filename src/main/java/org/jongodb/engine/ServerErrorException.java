package org.jongodb.engine;

/** A filter, update, or document the server rejects, carrying the server's error code. */
public final class ServerErrorException extends IllegalArgumentException {
    private final int code;
    private final String codeName;

    private ServerErrorException(final int code, final String codeName, final String message) {
        super(message);
        this.code = code;
        this.codeName = codeName;
    }

    static ServerErrorException badValue(final String message) {
        return new ServerErrorException(2, "BadValue", message);
    }

    static ServerErrorException failedToParse(final String message) {
        return new ServerErrorException(9, "FailedToParse", message);
    }

    static ServerErrorException typeMismatch(final String message) {
        return new ServerErrorException(14, "TypeMismatch", message);
    }

    static ServerErrorException of(final int code, final String codeName, final String message) {
        return new ServerErrorException(code, codeName, message);
    }

    static ServerErrorException location(final int code, final String message) {
        return new ServerErrorException(code, "Location" + code, message);
    }

    public int code() {
        return code;
    }

    public String codeName() {
        return codeName;
    }
}
