package org.jongodb.command;

import org.bson.BsonDocument;
import org.jongodb.engine.DocumentValidationException;
import org.jongodb.engine.DuplicateKeyException;
import org.jongodb.engine.ServerErrorException;
import org.jongodb.engine.UnsupportedFeatureException;

/**
 * Maps engine-level argument exceptions to deterministic command error envelopes.
 */
final class CommandExceptionMapper {
    private CommandExceptionMapper() {}

    /** Error of one write statement; anything unexpected is rethrown. */
    static BsonDocument fromWriteFailure(final RuntimeException exception) {
        if (exception instanceof DuplicateKeyException duplicate) {
            return CommandErrors.duplicateKey(duplicate.getMessage());
        }
        if (exception instanceof DocumentValidationException invalid) {
            return CommandErrors.documentValidationFailure(invalid);
        }
        if (exception instanceof IllegalArgumentException argument) {
            return fromIllegalArgument(argument);
        }
        throw exception;
    }

    static BsonDocument fromIllegalArgument(final IllegalArgumentException exception) {
        if (exception instanceof UnsupportedFeatureException unsupported) {
            return CommandErrors.notImplemented(
                    unsupported.getMessage() + " [feature=" + unsupported.featureKey() + "]");
        }
        if (exception instanceof ServerErrorException invalid) {
            return CommandErrors.error(invalid.getMessage(), invalid.code(), invalid.codeName());
        }
        final String message = exception.getMessage();
        if (message == null || message.isBlank()) {
            return CommandErrors.badValue("invalid argument");
        }
        return CommandErrors.badValue(message);
    }
}
