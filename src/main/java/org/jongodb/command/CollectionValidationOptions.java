package org.jongodb.command;

import java.util.List;
import java.util.Set;
import org.bson.BsonDocument;
import org.bson.BsonValue;

/** Reads {@code validator}, {@code validationLevel} and {@code validationAction} from {@code create} and {@code collMod}. */
final class CollectionValidationOptions {
    static final Set<String> FIELDS = Set.of("validator", "validationLevel", "validationAction");
    private static final Set<String> INTERNAL_DATABASES = Set.of("admin", "local", "config");

    private CollectionValidationOptions() {}

    /** Exactly one component is non-null. */
    record ParseResult(CommandStore.CollectionOptions options, BsonDocument error) {}

    static ParseResult parse(final BsonDocument command, final String commandName, final String namespace) {
        final BsonValue validator = value(command, "validator");
        if (validator != null && !validator.isDocument()) {
            return error(CommandErrors.wrongFieldType(commandName + ".validator", validator, "type 'object'"));
        }
        for (final String field : List.of("validationLevel", "validationAction")) {
            final BsonValue value = value(command, field);
            if (value == null) {
                continue;
            }
            if (!value.isString()) {
                return error(CommandErrors.wrongFieldType(commandName + "." + field, value, "type 'string'"));
            }
            final Set<String> allowed = field.equals("validationLevel")
                    ? Set.of("off", "strict", "moderate")
                    : Set.of("error", "warn");
            if (!allowed.contains(value.asString().getValue())) {
                return error(CommandErrors.error(
                        "Enumeration value '" + value.asString().getValue() + "' for field '" + commandName + "." + field
                                + "' is not a valid value.",
                        2,
                        "BadValue"));
            }
        }
        final String database = CommandCanonicalizer.readDatabase(command);
        if (validator != null && !validator.asDocument().isEmpty() && INTERNAL_DATABASES.contains(database)) {
            return error(CommandErrors.invalidOptions("Document validators are not allowed on collection " + namespace
                    + " in the " + database + " internal database"));
        }
        return new ParseResult(
                new CommandStore.CollectionOptions(
                        validator == null ? null : validator.asDocument(),
                        string(command, "validationLevel"),
                        string(command, "validationAction"),
                        new BsonDocument()),
                null);
    }

    /** The server treats an explicit null like an absent field. */
    private static BsonValue value(final BsonDocument command, final String field) {
        final BsonValue value = command.get(field);
        return value == null || value.isNull() ? null : value;
    }

    private static String string(final BsonDocument command, final String field) {
        return AdminCommandSupport.string(command, field);
    }

    private static ParseResult error(final BsonDocument error) {
        return new ParseResult(null, error);
    }
}
