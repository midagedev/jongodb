package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonString;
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
        final List<BsonDocument> documents = new ArrayList<>(documentsArray.size());
        for (final BsonValue value : documentsArray) {
            if (!value.isDocument()) {
                return CommandErrors.typeMismatch("all entries in documents must be BSON documents");
            }
            final BsonDocument document = value.asDocument();
            final BsonDocument idValidationError = validateIdDocument(document);
            if (idValidationError != null) {
                return idValidationError;
            }
            documents.add(document);
        }

        final boolean ordered = !command.containsKey("ordered") || command.getBoolean("ordered").getValue();
        final CommandStore target = CrudCommandOptionValidator.writeStore(store, command);
        try {
            final int insertedCount = target.insert(database, collection, List.copyOf(documents));
            return new BsonDocument()
                    .append("n", new BsonInt32(insertedCount))
                    .append("ok", new BsonDouble(1.0));
        } catch (final DuplicateKeyException | DocumentValidationException ignored) {
            return insertOneByOne(target, database, collection, documents, ordered);
        } catch (final UnsupportedFeatureException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }
    }

    private static BsonDocument insertOneByOne(
            final CommandStore target,
            final String database,
            final String collection,
            final List<BsonDocument> documents,
            final boolean ordered) {
        int insertedCount = 0;
        final BsonArray writeErrors = new BsonArray();
        for (int index = 0; index < documents.size(); index++) {
            try {
                insertedCount += target.insert(database, collection, List.of(documents.get(index)));
            } catch (final DuplicateKeyException exception) {
                writeErrors.add(new BsonDocument()
                        .append("index", new BsonInt32(index))
                        .append("code", new BsonInt32(11000))
                        .append("codeName", new BsonString("DuplicateKey"))
                        .append("errmsg", new BsonString(exception.getMessage())));
                if (ordered) {
                    break;
                }
            } catch (final DocumentValidationException exception) {
                writeErrors.add(CommandErrors.documentValidationWriteError(index, exception));
                if (ordered) {
                    break;
                }
            }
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

    private static BsonDocument validateIdDocument(final BsonDocument document) {
        final BsonValue idValue = document.get("_id");
        if (idValue == null || !idValue.isDocument()) {
            return null;
        }
        for (final String key : idValue.asDocument().keySet()) {
            if (key.startsWith("$")) {
                return CommandErrors.dollarPrefixedIdField(key);
            }
        }
        return null;
    }
}
