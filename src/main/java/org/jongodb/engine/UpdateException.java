package org.jongodb.engine;

/** An update rejected with the server's error code and code name. */
public final class UpdateException extends ServerErrorException {
    private UpdateException(final int code, final String codeName, final String message) {
        super(code, codeName, message);
    }

    static UpdateException badValue(final String message) {
        return new UpdateException(2, "BadValue", message);
    }

    static UpdateException failedToParse(final String message) {
        return new UpdateException(9, "FailedToParse", message);
    }

    static UpdateException typeMismatch(final String message) {
        return new UpdateException(14, "TypeMismatch", message);
    }

    static UpdateException pathNotViable(final String message) {
        return new UpdateException(28, "PathNotViable", message);
    }

    static UpdateException cannotBackfillArray(final String message) {
        return new UpdateException(34, "CannotBackfillArray", message);
    }

    static UpdateException conflict(final String message) {
        return new UpdateException(40, "ConflictingUpdateOperators", message);
    }

    static UpdateException dollarPrefixedFieldName(final String message) {
        return new UpdateException(52, "DollarPrefixedFieldName", message);
    }

    static UpdateException invalidIdField(final String message) {
        return new UpdateException(53, "InvalidIdField", message);
    }

    static UpdateException notSingleValueField(final String message) {
        return new UpdateException(54, "NotSingleValueField", message);
    }

    static UpdateException emptyFieldName(final String message) {
        return new UpdateException(56, "EmptyFieldName", message);
    }

    static UpdateException immutableField(final String message) {
        return new UpdateException(66, "ImmutableField", message);
    }

    static UpdateException notExactValueField(final String message) {
        return new UpdateException(111, "NotExactValueField", message);
    }

    static UpdateException queryFeatureNotAllowed(final String message) {
        return new UpdateException(224, "QueryFeatureNotAllowed", message);
    }
}
