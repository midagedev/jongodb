package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;

public final class UpdateCommandHandler implements CommandHandler {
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
                return CommandErrors.missingField("update.updates.u");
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

            final UpdateArrayFilters.ParseResult arrayFilters =
                    UpdateArrayFilters.parse(updateSpec.get("arrayFilters"));
            if (arrayFilters.error() != null) {
                return arrayFilters.error();
            }
            if (updatePipeline != null && !arrayFilters.filters().isEmpty()) {
                statements.add(Statement.invalid(
                        CommandErrors.failedToParse("arrayFilters may not be specified for pipeline-style updates")));
                continue;
            }

            if (updateDocument != null) {
                final BsonDocument updateValidationError = validateUpdateDocument(updateDocument, multi);
                if (updateValidationError != null) {
                    statements.add(Statement.invalid(updateValidationError));
                    continue;
                }
            }

            final BsonValue constants = updateSpec.get("c");
            if (constants != null && !constants.isDocument()) {
                return CommandErrors.typeMismatch("c must be a document");
            }
            if (constants != null && updatePipeline == null) {
                return CommandErrors.badValue("Constant values may only be specified for pipeline updates");
            }

            statements.add(Statement.valid(
                    updateSpec,
                    new CommandStore.UpdateRequest(
                            query,
                            updateDocument,
                            updatePipeline,
                            multi,
                            upsert,
                            arrayFilters.filters(),
                            CrudCommandOptionValidator.collationOrSimple(updateSpec, "collation"),
                            constants == null ? null : constants.asDocument())));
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
                    IndexHint.resolve(store, database, collection, statements.get(index).spec());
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
    private record Statement(BsonDocument spec, CommandStore.UpdateRequest request, BsonDocument error) {
        static Statement valid(final BsonDocument spec, final CommandStore.UpdateRequest request) {
            return new Statement(spec, request, null);
        }

        static Statement invalid(final BsonDocument error) {
            return new Statement(null, null, error);
        }
    }

    private static BsonDocument validateUpdateDocument(final BsonDocument updateDocument, final boolean multi) {
        final boolean replacement = updateDocument.isEmpty() || !updateDocument.getFirstKey().startsWith("$");
        return multi && replacement
                ? CommandErrors.failedToParse("multi update is not supported for replacement-style update")
                : null;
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
