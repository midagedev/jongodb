package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.jongodb.engine.DocumentValidationException;
import org.jongodb.engine.DuplicateKeyException;
import org.jongodb.engine.UnsupportedFeatureException;

public final class InsertCommandHandler implements CommandHandler {
    private final CommandStore store;

    public InsertCommandHandler(final CommandStore store) {
        this.store = store;
    }

    @Override
    public BsonDocument handle(final BsonDocument command) {
        final String database = readDatabase(command);
        final String collection = readRequiredString(command, "insert");
        if (collection == null) {
            return CommandErrors.typeMismatch("insert must be a string");
        }

        BsonDocument optionError = CrudCommandOptionValidator.validateOrdered(command);
        if (optionError != null) {
            return optionError;
        }
        optionError = CrudCommandOptionValidator.validateWriteConcern(command);
        if (optionError != null) {
            return optionError;
        }
        optionError = CrudCommandOptionValidator.validateReadConcern(command);
        if (optionError != null) {
            return optionError;
        }

        optionError = CrudCommandOptionValidator.validateBypassDocumentValidation(command, "insert");
        if (optionError != null) {
            return optionError;
        }

        final BsonValue documentsValue = command.get("documents");
        if (documentsValue == null || !documentsValue.isArray()) {
            return CommandErrors.typeMismatch("documents must be an array");
        }

        final BsonArray documentsArray = documentsValue.asArray();
        if (documentsArray.isEmpty()) {
            return CommandErrors.invalidLength("Write batch sizes must be between 1 and 100000. Got 0 operations.");
        }
        final List<BsonDocument> documents = new ArrayList<>(documentsArray.size());
        boolean validIds = true;
        for (final BsonValue value : documentsArray) {
            if (!value.isDocument()) {
                return CommandErrors.typeMismatch("all entries in documents must be BSON documents");
            }
            documents.add(value.asDocument());
            validIds &= validateId(value.asDocument()) == null;
        }

        final boolean ordered = !command.containsKey("ordered") || command.getBoolean("ordered").getValue();
        final CommandStore target = CrudCommandOptionValidator.writeStore(store, command);
        if (validIds) {
            try {
                final int insertedCount = target.insert(database, collection, List.copyOf(documents));
                return new BsonDocument()
                        .append("n", new BsonInt32(insertedCount))
                        .append("ok", new BsonDouble(1.0));
            } catch (final UnsupportedFeatureException exception) {
                return CommandExceptionMapper.fromIllegalArgument(exception);
            } catch (final DuplicateKeyException | IllegalArgumentException | DocumentValidationException ignored) {
                // Inserted one by one below to find the documents at fault.
            }
        }
        return insertOneByOne(target, database, collection, documents, ordered);
    }

    private static BsonDocument insertOneByOne(
            final CommandStore target,
            final String database,
            final String collection,
            final List<BsonDocument> documents,
            final boolean ordered) {
        int insertedCount = 0;
        final BsonArray writeErrors = new BsonArray();
        for (int index = 0; index < documents.size() && (writeErrors.isEmpty() || !ordered); index++) {
            BsonDocument error = validateId(documents.get(index));
            if (error == null) {
                try {
                    insertedCount += target.insert(database, collection, List.of(documents.get(index)));
                    continue;
                } catch (final RuntimeException exception) {
                    error = CommandExceptionMapper.fromWriteFailure(exception);
                }
            }
            writeErrors.add(CommandErrors.writeError(index, error));
        }
        final BsonDocument response = new BsonDocument().append("n", new BsonInt32(insertedCount));
        if (!writeErrors.isEmpty()) {
            response.append("writeErrors", writeErrors);
        }
        return response.append("ok", new BsonDouble(1.0));
    }

    private static String readDatabase(final BsonDocument command) {
        final BsonValue value = command.get("$db");
        if (value == null || !value.isString()) {
            return "test";
        }
        return value.asString().getValue();
    }

    private static String readRequiredString(final BsonDocument command, final String key) {
        final BsonValue value = command.get(key);
        if (!(value instanceof BsonString bsonString)) {
            return null;
        }
        return bsonString.getValue();
    }

    private static BsonDocument validateId(final BsonDocument document) {
        final BsonValue idValue = document.get("_id");
        if (idValue == null) {
            return null;
        }
        if (idValue.isArray() || idValue.isRegularExpression() || idValue.getBsonType() == BsonType.UNDEFINED) {
            return CommandErrors.invalidIdField("The '_id' value cannot be of type "
                    + (idValue.isArray() ? "array" : idValue.isRegularExpression() ? "regex" : "undefined"));
        }
        if (idValue.isDocument()) {
            for (final String key : idValue.asDocument().keySet()) {
                if (key.startsWith("$")) {
                    return CommandErrors.dollarPrefixedIdField(key);
                }
            }
        }
        return null;
    }
}
