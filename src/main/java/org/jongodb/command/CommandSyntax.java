package org.jongodb.command;

import java.util.Map;
import java.util.Set;
import org.bson.BsonDocument;
import org.bson.BsonValue;

/** Checks every command gets before its handler runs: the namespace, unknown fields, and {@code maxTimeMS}. */
final class CommandSyntax {
    private static final Set<String> GENERIC_FIELDS = Set.of(
            "comment", "maxTimeMS", "maxTimeMSOpOnly", "readConcern", "writeConcern", "readPreference", "lsid",
            "txnNumber", "txnRetryCounter", "autocommit", "startTransaction", "stmtId", "stmtIds", "apiVersion",
            "apiStrict", "apiDeprecationErrors", "bypassDocumentValidation", "help");

    /** Fields by lower-case command name. Commands that only jongodb has, such as countDocuments, are not listed. */
    private static final Map<String, Set<String>> FIELDS = Map.of(
            "insert", Set.of("insert", "documents", "ordered"),
            "update", Set.of("update", "updates", "ordered", "let"),
            "delete", Set.of("delete", "deletes", "ordered", "let"),
            "count", Set.of("count", "query", "limit", "skip", "hint", "collation", "fields"),
            "distinct", Set.of("distinct", "key", "query", "collation", "hint"),
            "aggregate", Set.of(
                    "aggregate", "pipeline", "explain", "cursor", "allowDiskUse", "hint", "collation", "let"),
            "createindexes", Set.of("createIndexes", "indexes", "commitQuorum", "ignoreUnknownIndexOptions"),
            "listindexes", Set.of("listIndexes", "cursor"),
            "drop", Set.of("drop"));

    private static final Set<String> UPDATE_FIELDS = Set.of(
            "q", "u", "c", "multi", "upsert", "upsertSupplied", "arrayFilters", "hint", "collation", "sampleId");
    private static final Set<String> DELETE_FIELDS = Set.of("q", "limit", "collation", "hint", "sampleId");

    /** Commands that write to the collection they name, creating it when it is missing. */
    private static final Set<String> CREATING_COMMANDS = Set.of("insert", "update", "findandmodify", "createindexes");

    private static final Set<String> COLLECTION_COMMANDS = Set.of(
            "insert", "update", "delete", "find", "findandmodify", "aggregate", "count", "distinct", "createindexes",
            "listindexes", "drop");

    private CommandSyntax() {}

    static BsonDocument validate(final String commandName, final BsonDocument command) {
        final String name = command.getFirstKey();
        final Set<String> fields = FIELDS.get(commandName);
        if (fields != null) {
            final String unknown = unknownField(command, fields, name);
            if (unknown != null) {
                return CommandErrors.unknownField(name, unknown);
            }
        }
        final BsonDocument statementError = switch (commandName) {
            case "update" -> validateStatements(command.get("updates"), "update.updates", UPDATE_FIELDS);
            case "delete" -> validateStatements(command.get("deletes"), "delete.deletes", DELETE_FIELDS);
            default -> null;
        };
        if (statementError != null) {
            return statementError;
        }
        final BsonDocument timeError = validateMaxTime(command.get("maxTimeMS"));
        return timeError != null || !COLLECTION_COMMANDS.contains(commandName)
                ? timeError
                : validateNamespace(commandName, command);
    }

    private static BsonDocument validateStatements(
            final BsonValue statements, final String context, final Set<String> fields) {
        if (statements == null || !statements.isArray()) {
            return null;
        }
        for (final BsonValue statement : statements.asArray()) {
            final String unknown = statement.isDocument() ? unknownField(statement.asDocument(), fields, null) : null;
            if (unknown != null) {
                return CommandErrors.unknownField(context, unknown);
            }
        }
        return null;
    }

    /** {@code commandField} is the command name as the client spelled it; any capitalization is accepted. */
    private static String unknownField(
            final BsonDocument document, final Set<String> fields, final String commandField) {
        for (final String field : document.keySet()) {
            if (fields.contains(field) || field.equals(commandField)) {
                continue;
            }
            if (commandField == null || (!field.startsWith("$") && !GENERIC_FIELDS.contains(field))) {
                return field;
            }
        }
        return null;
    }

    private static BsonDocument validateMaxTime(final BsonValue value) {
        if (value == null) {
            return null;
        }
        if (!value.isNumber()) {
            return CommandErrors.badValue("maxTimeMS must be a number");
        }
        final Long milliseconds = CrudCommandOptionValidator.readIntegralLong(value);
        if (milliseconds == null) {
            return CommandErrors.badValue("maxTimeMS has non-integral value");
        }
        if (milliseconds < 0 || milliseconds > Integer.MAX_VALUE) {
            return CommandErrors.badValue(
                    milliseconds + " value for maxTimeMS is out of range [0, " + Integer.MAX_VALUE + "]");
        }
        return null;
    }

    private static BsonDocument validateNamespace(final String commandName, final BsonDocument command) {
        final BsonValue value = command.get(command.getFirstKey());
        if (!value.isString()) {
            return null;
        }
        final String collection = value.asString().getValue();
        final BsonValue databaseValue = command.get("$db");
        final String database =
                databaseValue != null && databaseValue.isString() ? databaseValue.asString().getValue() : "test";
        final String namespace = database + "." + collection;
        if (collection.isEmpty()) {
            return CommandErrors.invalidNamespace("Invalid namespace specified '" + namespace + "'");
        }
        if (collection.startsWith(".")) {
            return CommandErrors.invalidNamespace("Collection names cannot start with '.': " + collection);
        }
        if (collection.indexOf('$') >= 0 && !collection.startsWith("$cmd")) {
            return CommandErrors.invalidNamespace("Invalid collection name specified '" + namespace + "'");
        }
        if (CREATING_COMMANDS.contains(commandName)
                && collection.startsWith("system.")
                && !collection.equals("system.js")) {
            return CommandErrors.invalidNamespace("Invalid system namespace: " + namespace);
        }
        return null;
    }
}
