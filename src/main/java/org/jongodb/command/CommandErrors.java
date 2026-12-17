package org.jongodb.command;

import java.util.List;
import java.util.Locale;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonNumber;
import org.bson.BsonString;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.jongodb.engine.DocumentValidationException;
import org.jongodb.engine.DuplicateKeyException;

/**
 * Catalog of wire-compatible command errors used by command handlers.
 */
final class CommandErrors {
    private static final int CODE_COMMAND_NOT_FOUND = 59;
    private static final int CODE_DOLLAR_PREFIXED_FIELD_NAME = 52;
    private static final int CODE_FAILED_TO_PARSE = 9;
    private static final int CODE_BAD_VALUE = 2;
    private static final int CODE_TYPE_MISMATCH = 14;
    private static final int CODE_NOT_IMPLEMENTED = 238;
    private static final int CODE_NAMESPACE_NOT_FOUND = 26;
    private static final int CODE_CURSOR_NOT_FOUND = 43;
    private static final int CODE_NO_SUCH_TRANSACTION = 251;
    private static final int CODE_TRANSACTION_COMMITTED = 256;
    private static final int CODE_INDEX_OPTIONS_CONFLICT = 85;
    private static final int CODE_INDEX_KEY_SPECS_CONFLICT = 86;
    private static final int CODE_WRITE_CONFLICT = 112;
    private static final int CODE_DUPLICATE_KEY = 11000;
    private static final int CODE_NAMESPACE_EXISTS = 48;
    private static final int CODE_INDEX_NOT_FOUND = 27;
    private static final int CODE_NO_REPLICATION_ENABLED = 76;
    private static final int CODE_INVALID_NAMESPACE = 73;
    private static final int CODE_ILLEGAL_OPERATION = 20;
    private static final int CODE_INVALID_OPTIONS = 72;
    private static final int CODE_DOCUMENT_VALIDATION_FAILURE = 121;
    private static final int CODE_INVALID_LENGTH = 16;
    private static final int CODE_INVALID_ID_FIELD = 53;

    private CommandErrors() {}

    static BsonDocument commandNotFound(final String commandName) {
        return error("no such command: " + commandName, CODE_COMMAND_NOT_FOUND, "CommandNotFound");
    }

    static BsonDocument badValue(final String message) {
        return error(message, CODE_BAD_VALUE, "BadValue");
    }

    static BsonDocument failedToParse(final String message) {
        return error(message, CODE_FAILED_TO_PARSE, "FailedToParse");
    }

    /** A failure the server identifies by number only. */
    static BsonDocument location(final int code, final String message) {
        return error(message, code, "Location" + code);
    }

    static BsonDocument unknownField(final String request, final String field) {
        return error("BSON field '" + request + "." + field + "' is an unknown field.", 40415, "IDLUnknownField");
    }

    static BsonDocument negativeField(final String field, final long value) {
        return location(51024, "BSON field '" + field + "' value must be >= 0, actual value '" + value + "'");
    }

    static BsonDocument missingField(final String field) {
        return error("BSON field '" + field + "' is missing but a required field", 40414, "IDLFailedToParse");
    }

    static BsonDocument typeMismatch(final String message) {
        return error(message, CODE_TYPE_MISMATCH, "TypeMismatch");
    }

    static BsonDocument unknownField(final String field) {
        return error("BSON field '" + field + "' is an unknown field.", 40415, "IDLUnknownField");
    }

    static BsonDocument dollarPrefixedIdField(final String fieldName) {
        return error(
                "_id fields may not contain '$'-prefixed fields: " + fieldName + " is not valid for storage",
                CODE_DOLLAR_PREFIXED_FIELD_NAME,
                "DollarPrefixedFieldName");
    }

    static BsonDocument notImplemented(final String message) {
        return errorWithLabels(message, CODE_NOT_IMPLEMENTED, "NotImplemented", List.of("UnsupportedFeature"));
    }

    static BsonDocument noSuchTransaction(final String commandName) {
        return error(commandName + " requires an active transaction", CODE_NO_SUCH_TRANSACTION, "NoSuchTransaction");
    }

    static BsonDocument noSuchTransactionWithTransientLabel(final String commandName) {
        return errorWithLabels(
                commandName + " requires an active transaction",
                CODE_NO_SUCH_TRANSACTION,
                "NoSuchTransaction",
                List.of("TransientTransactionError"));
    }

    static BsonDocument noSuchTransactionWithUnknownCommitResultLabel(final String commandName) {
        return errorWithLabels(
                commandName + " requires an active transaction",
                CODE_NO_SUCH_TRANSACTION,
                "NoSuchTransaction",
                List.of("UnknownTransactionCommitResult"));
    }

    static BsonDocument transactionCommitted(final String message) {
        return error(message, CODE_TRANSACTION_COMMITTED, "TransactionCommitted");
    }

    static BsonDocument writeConflict(final String message) {
        return errorWithLabels(
                message, CODE_WRITE_CONFLICT, "WriteConflict", List.of("TransientTransactionError"));
    }

    static BsonDocument indexOptionsConflict(final String message) {
        return error(message, CODE_INDEX_OPTIONS_CONFLICT, "IndexOptionsConflict");
    }

    static BsonDocument indexKeySpecsConflict(final String message) {
        return error(message, CODE_INDEX_KEY_SPECS_CONFLICT, "IndexKeySpecsConflict");
    }

    static BsonDocument duplicateKey(final DuplicateKeyException exception) {
        return duplicateKey(null, exception);
    }

    static BsonDocument duplicateKey(final String context, final DuplicateKeyException exception) {
        final String message = (context == null ? "" : context + " :: caused by :: ") + exception.getMessage();
        return error(message, CODE_DUPLICATE_KEY, "DuplicateKey")
                .append("keyPattern", EngineBackedCommandStore.toBsonDocument(exception.keyPattern()))
                .append("keyValue", EngineBackedCommandStore.toBsonDocument(exception.keyValue()));
    }

    static BsonDocument namespaceNotFound(final String namespace) {
        return error("ns not found: " + namespace, CODE_NAMESPACE_NOT_FOUND, "NamespaceNotFound");
    }

    static BsonDocument namespaceExists(final String message) {
        return error(message, CODE_NAMESPACE_EXISTS, "NamespaceExists");
    }

    static BsonDocument indexNotFound(final String message) {
        return error(message, CODE_INDEX_NOT_FOUND, "IndexNotFound");
    }

    static BsonDocument noReplicationEnabled(final String message) {
        return error(message, CODE_NO_REPLICATION_ENABLED, "NoReplicationEnabled");
    }

    static BsonDocument invalidNamespace(final String message) {
        return error(message, CODE_INVALID_NAMESPACE, "InvalidNamespace");
    }

    static BsonDocument invalidOptions(final String message) {
        return error(message, CODE_INVALID_OPTIONS, "InvalidOptions");
    }

    static BsonDocument illegalOperation(final String message) {
        return error(message, CODE_ILLEGAL_OPERATION, "IllegalOperation");
    }

    static BsonDocument cursorNotFound(final long cursorId) {
        return error("cursor not found: " + cursorId, CODE_CURSOR_NOT_FOUND, "CursorNotFound");
    }

    static BsonDocument wrongFieldType(final String field, final BsonValue value, final String expected) {
        return typeMismatch("BSON field '" + field + "' is the wrong type '" + typeName(value.getBsonType())
                + "', expected " + expected);
    }

    /** {@code context} is the prefix the server puts before the message of commands that do not report writeErrors. */
    static BsonDocument documentValidationFailure(final String context, final DocumentValidationException exception) {
        final BsonDocument failure = documentValidationFailure(exception);
        return failure.append("errmsg", new BsonString(context + " :: caused by :: " + exception.getMessage()));
    }

    /** Turns a command error into an entry of {@code writeErrors}; the server sends no codeName there. */
    /** A counter the server reports as an int unless it needs a long. */
    static BsonNumber count(final long value) {
        return value == (int) value ? new BsonInt32((int) value) : new BsonInt64(value);
    }

    static BsonDocument writeError(final int index, final BsonDocument error) {
        final BsonDocument entry = new BsonDocument()
                .append("index", new BsonInt32(index))
                .append("code", error.get("code"))
                .append("errmsg", error.get("errmsg"));
        for (final String detail : List.of("errInfo", "keyPattern", "keyValue")) {
            if (error.containsKey(detail)) {
                entry.append(detail, error.get(detail));
            }
        }
        return entry;
    }

    /** An unsupported feature fails the whole command, so that it cannot be mistaken for a data error. */
    static boolean isUnsupported(final BsonDocument error) {
        return error.getInt32("code").getValue() == CODE_NOT_IMPLEMENTED;
    }

    static BsonDocument documentValidationFailure(final DocumentValidationException exception) {
        return error(exception.getMessage(), CODE_DOCUMENT_VALIDATION_FAILURE, "DocumentValidationFailure")
                .append("errInfo", EngineBackedCommandStore.toBsonDocument(exception.errInfo()));
    }

    static BsonDocument invalidLength(final String message) {
        return error(message, CODE_INVALID_LENGTH, "InvalidLength");
    }

    static BsonDocument invalidIdField(final String message) {
        return error(message, CODE_INVALID_ID_FIELD, "InvalidIdField");
    }

    /** A number other than zero or {@code true}: what the server takes for a set flag. */
    static boolean truthy(final BsonValue value) {
        return value != null
                && (value.isBoolean()
                        ? value.asBoolean().getValue()
                        : value.isNumber() && value.asNumber().doubleValue() != 0);
    }

    static String render(final BsonValue value) {
        final String wrapped = new BsonDocument("v", value).toJson();
        return wrapped.substring(wrapped.indexOf(':') + 2, wrapped.length() - 1);
    }

    static String typeName(final BsonType type) {
        return switch (type) {
            case INT32 -> "int";
            case INT64 -> "long";
            case DOCUMENT -> "object";
            case BOOLEAN -> "bool";
            case DATE_TIME -> "date";
            case OBJECT_ID -> "objectId";
            case BINARY -> "binData";
            case DECIMAL128 -> "decimal";
            case REGULAR_EXPRESSION -> "regex";
            default -> type.name().toLowerCase(Locale.ROOT);
        };
    }

    static BsonDocument error(final String message, final int code, final String codeName) {
        return new BsonDocument()
                .append("ok", new BsonDouble(0.0))
                .append("errmsg", new BsonString(message))
                .append("code", new BsonInt32(code))
                .append("codeName", new BsonString(codeName));
    }

    private static BsonDocument errorWithLabels(
            final String message, final int code, final String codeName, final List<String> labels) {
        final BsonArray errorLabels = new BsonArray();
        for (final String label : labels) {
            errorLabels.add(new BsonString(label));
        }
        return error(message, code, codeName).append("errorLabels", errorLabels);
    }
}
