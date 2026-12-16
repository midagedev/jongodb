package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;

public final class UpdateCommandHandler implements CommandHandler {
    private static final Set<String> SUPPORTED_OPERATORS =
            Set.of(
                    "$set", "$setOnInsert", "$inc", "$min", "$max", "$unset", "$addToSet", "$push", "$pull",
                    "$pullAll", "$pop", "$mul", "$rename", "$currentDate");

    private final CommandStore store;

    public UpdateCommandHandler(final CommandStore store) {
        this.store = store;
    }

    @Override
    public BsonDocument handle(final BsonDocument command) {
        final String database = readDatabase(command);
        final String collection = readRequiredString(command, "update");
        if (collection == null) {
            return CommandErrors.typeMismatch("update must be a string");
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

        optionError = CrudCommandOptionValidator.validateBypassDocumentValidation(command, "update");
        if (optionError != null) {
            return optionError;
        }

        final BsonValue updatesValue = command.get("updates");
        if (updatesValue == null || !updatesValue.isArray()) {
            return CommandErrors.typeMismatch("updates must be an array");
        }

        final BsonArray updatesArray = updatesValue.asArray();
        if (updatesArray.isEmpty()) {
            return CommandErrors.invalidLength("Write batch sizes must be between 1 and 100000. Got 0 operations.");
        }

        final List<Statement> statements = new ArrayList<>(updatesArray.size());
        for (final BsonValue value : updatesArray) {
            if (!value.isDocument()) {
                return CommandErrors.typeMismatch("all entries in updates must be BSON documents");
            }

            final BsonDocument updateSpec = value.asDocument();
            final BsonDocument query = readRequiredDocument(updateSpec, "q");
            if (query == null) {
                return CommandErrors.typeMismatch("q must be a document");
            }

            final BsonValue updateValue = updateSpec.get("u");
            final BsonDocument updateDocument;
            final BsonArray updatePipeline;
            if (updateValue == null) {
                return CommandErrors.typeMismatch("u must be a document or array");
            } else if (updateValue.isDocument()) {
                updateDocument = updateValue.asDocument();
                updatePipeline = null;
            } else if (updateValue.isArray()) {
                final UpdatePipelineSubset.ParseResult parsedPipeline = UpdatePipelineSubset.parse(updateValue.asArray());
                if (parsedPipeline.error() != null) {
                    statements.add(Statement.invalid(parsedPipeline.error()));
                    continue;
                }
                updateDocument = null;
                updatePipeline = parsedPipeline.updatePipeline();
            } else {
                return CommandErrors.typeMismatch("u must be a document or array");
            }

            optionError = CrudCommandOptionValidator.validateHint(updateSpec, "hint");
            if (optionError != null) {
                return optionError;
            }
            optionError = CrudCommandOptionValidator.validateCollation(updateSpec, "collation");
            if (optionError != null) {
                return optionError;
            }

            final BsonValue multiValue = updateSpec.get("multi");
            final boolean multi;
            if (multiValue == null) {
                multi = false;
            } else if (!multiValue.isBoolean()) {
                return CommandErrors.typeMismatch("multi must be a boolean");
            } else {
                multi = multiValue.asBoolean().getValue();
            }

            final BsonValue upsertValue = updateSpec.get("upsert");
            final boolean upsert;
            if (upsertValue != null && !upsertValue.isBoolean()) {
                return CommandErrors.typeMismatch("upsert must be a boolean");
            } else if (upsertValue == null) {
                upsert = false;
            } else {
                upsert = upsertValue.asBoolean().getValue();
            }

            final UpdateArrayFiltersSubset.ParseResult parsedArrayFilters =
                    UpdateArrayFiltersSubset.parse(updateSpec.get("arrayFilters"));
            if (parsedArrayFilters.error() != null) {
                return parsedArrayFilters.error();
            }
            if (updatePipeline != null && !parsedArrayFilters.parsed().isEmpty()) {
                statements.add(Statement.invalid(
                        CommandErrors.failedToParse("arrayFilters may not be specified for pipeline-style updates")));
                continue;
            }

            if (updateDocument != null) {
                final BsonDocument updateValidationError =
                        validateUpdateDocument(updateDocument, multi, parsedArrayFilters.parsed());
                if (updateValidationError != null) {
                    statements.add(Statement.invalid(updateValidationError));
                    continue;
                }
            }

            statements.add(Statement.valid(updatePipeline == null
                    ? new CommandStore.UpdateRequest(
                            query, updateDocument, multi, upsert, parsedArrayFilters.parsed().filters())
                    : new CommandStore.UpdateRequest(query, updatePipeline, multi, upsert)));
        }

        for (final Statement statement : statements) {
            if (statement.error() != null && CommandErrors.isUnsupported(statement.error())) {
                return statement.error();
            }
        }

        final boolean ordered = !command.containsKey("ordered") || command.getBoolean("ordered").getValue();
        final CommandStore target = CrudCommandOptionValidator.writeStore(store, command);
        int matchedCount = 0;
        int modifiedCount = 0;
        final BsonArray upserted = new BsonArray();
        final BsonArray writeErrors = new BsonArray();
        for (int index = 0; index < statements.size() && (writeErrors.isEmpty() || !ordered); index++) {
            BsonDocument error = statements.get(index).error();
            if (error == null) {
                try {
                    final CommandStore.UpdateResult result =
                            target.update(database, collection, List.of(statements.get(index).request()));
                    matchedCount += result.matchedCount();
                    modifiedCount += result.modifiedCount();
                    for (final CommandStore.Upserted upsertedEntry : result.upserted()) {
                        upserted.add(new BsonDocument()
                                .append("index", new BsonInt32(index))
                                .append("_id", upsertedEntry.id()));
                    }
                    continue;
                } catch (final RuntimeException exception) {
                    error = CommandExceptionMapper.fromWriteFailure(exception);
                    if (CommandErrors.isUnsupported(error)) {
                        return error;
                    }
                }
            }
            writeErrors.add(CommandErrors.writeError(index, error));
        }

        final BsonDocument response = new BsonDocument()
                .append("n", new BsonInt32(matchedCount + upserted.size()))
                .append("nModified", new BsonInt32(modifiedCount));

        if (!upserted.isEmpty()) {
            response.append("upserted", upserted);
        }
        if (!writeErrors.isEmpty()) {
            response.append("writeErrors", writeErrors);
        }

        return response.append("ok", new BsonDouble(1.0));
    }

    /** One entry of {@code updates}: either a request to run or the error its own content causes. */
    private record Statement(CommandStore.UpdateRequest request, BsonDocument error) {
        static Statement valid(final CommandStore.UpdateRequest request) {
            return new Statement(request, null);
        }

        static Statement invalid(final BsonDocument error) {
            return new Statement(null, error);
        }
    }

    private static BsonDocument validateUpdateDocument(
            final BsonDocument updateDocument,
            final boolean multi,
            final UpdateArrayFiltersSubset.ParsedArrayFilters parsedArrayFilters) {
        if (updateDocument.isEmpty()) {
            return CommandErrors.badValue("u must not be empty");
        }

        final boolean operatorStyle = updateDocument.getFirstKey().startsWith("$");
        for (final String key : updateDocument.keySet()) {
            final boolean currentOperatorStyle = key.startsWith("$");
            if (currentOperatorStyle != operatorStyle) {
                return CommandErrors.badValue("u must either be an operator document or a replacement document");
            }
        }

        if (!operatorStyle) {
            if (!parsedArrayFilters.isEmpty()) {
                return CommandErrors.badValue("arrayFilters is only supported for operator updates");
            }
            if (multi) {
                return CommandErrors.failedToParse("multi update is not supported for replacement-style update");
            }
            return null;
        }

        for (final String key : updateDocument.keySet()) {
            if (!SUPPORTED_OPERATORS.contains(key)) {
                return CommandErrors.badValue("unsupported update operator: " + key);
            }
        }

        final BsonValue setValue = updateDocument.get("$set");
        if (setValue != null && !setValue.isDocument()) {
            return CommandErrors.typeMismatch("$set must be a document");
        }

        final BsonValue setOnInsertValue = updateDocument.get("$setOnInsert");
        if (setOnInsertValue != null && !setOnInsertValue.isDocument()) {
            return CommandErrors.typeMismatch("$setOnInsert must be a document");
        }

        final BsonValue incValue = updateDocument.get("$inc");
        if (incValue != null && !incValue.isDocument()) {
            return CommandErrors.typeMismatch("$inc must be a document");
        }

        final BsonValue minValue = updateDocument.get("$min");
        if (minValue != null && !minValue.isDocument()) {
            return CommandErrors.typeMismatch("$min must be a document");
        }

        final BsonValue maxValue = updateDocument.get("$max");
        if (maxValue != null && !maxValue.isDocument()) {
            return CommandErrors.typeMismatch("$max must be a document");
        }

        final BsonValue unsetValue = updateDocument.get("$unset");
        if (unsetValue != null && !unsetValue.isDocument()) {
            return CommandErrors.typeMismatch("$unset must be a document");
        }

        final BsonValue addToSetValue = updateDocument.get("$addToSet");
        if (addToSetValue != null && !addToSetValue.isDocument()) {
            return CommandErrors.typeMismatch("$addToSet must be a document");
        }

        return UpdateArrayFiltersSubset.validateUpdatePaths(updateDocument, parsedArrayFilters);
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

    private static BsonDocument readRequiredDocument(final BsonDocument command, final String key) {
        final BsonValue value = command.get(key);
        if (value == null || !value.isDocument()) {
            return null;
        }
        return value.asDocument();
    }
}
