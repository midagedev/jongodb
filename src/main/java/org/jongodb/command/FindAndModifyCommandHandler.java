package org.jongodb.command;

import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonValue;
import org.jongodb.engine.CollationSupport;
import org.jongodb.engine.DocumentValidationException;
import org.jongodb.engine.DuplicateKeyException;
import org.jongodb.engine.Projection;

public final class FindAndModifyCommandHandler implements CommandHandler {
    private final CommandStore store;

    public FindAndModifyCommandHandler(final CommandStore store) {
        this.store = store;
    }

    @Override
    public BsonDocument handle(final BsonDocument command) {
        final String database = readDatabase(command);
        final String collection = readCollection(command);
        if (collection == null) {
            return CommandErrors.typeMismatch("findAndModify must be a string");
        }
        BsonDocument optionError = CrudCommandOptionValidator.validateCollation(command, "collation");
        if (optionError != null) {
            return optionError;
        }
        optionError = CrudCommandOptionValidator.validateBypassDocumentValidation(command, "findAndModify");
        if (optionError != null) {
            return optionError;
        }
        final CollationSupport.Config collation = CrudCommandOptionValidator.collationOrSimple(command, "collation");

        final BsonDocument query;
        final BsonValue queryValue = command.get("query");
        if (queryValue == null) {
            query = new BsonDocument();
        } else if (!queryValue.isDocument()) {
            return CommandErrors.typeMismatch("query must be a document");
        } else {
            query = queryValue.asDocument();
        }

        final boolean remove = readBoolean(command.get("remove"), false);
        if (command.containsKey("remove") && !command.get("remove").isBoolean()) {
            return CommandErrors.typeMismatch("remove must be a boolean");
        }

        final boolean returnNew = readBoolean(command.get("new"), false);
        if (command.containsKey("new") && !command.get("new").isBoolean()) {
            return CommandErrors.typeMismatch("new must be a boolean");
        }

        final boolean upsert = readBoolean(command.get("upsert"), false);
        if (command.containsKey("upsert") && !command.get("upsert").isBoolean()) {
            return CommandErrors.typeMismatch("upsert must be a boolean");
        }

        final BsonDocument sort;
        final BsonValue sortValue = command.get("sort");
        if (sortValue == null) {
            sort = new BsonDocument();
        } else if (!sortValue.isDocument()) {
            return CommandErrors.typeMismatch("sort must be a document");
        } else {
            sort = sortValue.asDocument();
        }

        if (command.containsKey("fields") && command.containsKey("projection")) {
            return CommandErrors.badValue("fields and projection cannot both be specified");
        }
        final BsonValue fieldsValue = command.containsKey("projection")
                ? command.get("projection")
                : command.get("fields");
        final Projection.Parsed projection;
        if (fieldsValue == null) {
            projection = Projection.parse(null);
        } else if (!fieldsValue.isDocument()) {
            return CommandErrors.typeMismatch("projection must be a document");
        } else {
            try {
                projection = Projection.parse(fieldsValue.asDocument());
            } catch (final Projection.Failure failure) {
                return FindCommandHandler.projectionError(failure);
            }
            if (returnNew && fieldsValue.asDocument().keySet().stream().anyMatch(field -> field.endsWith(".$"))) {
                return CommandErrors.badValue("cannot use a positional projection and return the new document");
            }
        }

        final BsonValue updateValue = command.get("update");
        if (remove) {
            if (updateValue != null) {
                return CommandErrors.failedToParse("Cannot specify both an update and remove=true");
            }
            if (returnNew) {
                return CommandErrors.failedToParse("Cannot specify both new=true and remove=true;"
                        + " 'remove' always returns the deleted document");
            }
            if (upsert) {
                return CommandErrors.failedToParse("Cannot specify both upsert=true and remove=true ");
            }
        }
        if (!remove && (updateValue == null || (!updateValue.isDocument() && !updateValue.isArray()))) {
            return CommandErrors.failedToParse(updateValue == null
                    ? "Either an update or remove=true must be specified"
                    : "Update argument must be either an object or an array");
        }
        final BsonDocument update = updateValue != null && updateValue.isDocument() ? updateValue.asDocument() : null;
        final BsonArray updatePipeline;
        if (updateValue != null && updateValue.isArray()) {
            final UpdatePipelineSubset.ParseResult parsedPipeline = UpdatePipelineSubset.parse(updateValue.asArray());
            if (parsedPipeline.error() != null) {
                return parsedPipeline.error();
            }
            updatePipeline = parsedPipeline.updatePipeline();
        } else {
            updatePipeline = null;
        }
        final UpdateArrayFilters.ParseResult arrayFilters = UpdateArrayFilters.parse(command.get("arrayFilters"));
        if (arrayFilters.error() != null) {
            return arrayFilters.error();
        }
        if (remove && !arrayFilters.filters().isEmpty()) {
            return CommandErrors.badValue("arrayFilters is not allowed when remove=true");
        }
        if (updatePipeline != null && !arrayFilters.filters().isEmpty()) {
            return CommandErrors.badValue("arrayFilters is not allowed with pipeline updates");
        }

        try {
            IndexHint.resolve(store, database, collection, command);
            final CommandStore.FindAndModifyOutcome outcome = CrudCommandOptionValidator.writeStore(store, command).findAndModify(
                    database,
                    collection,
                    new CommandStore.FindAndModifyRequest(
                            query,
                            sort,
                            collation,
                            remove,
                            update,
                            updatePipeline,
                            upsert,
                            arrayFilters.filters()));
            if (remove) {
                return removeSuccessResponse(
                        outcome.matched(), Projection.apply(outcome.before(), projection, query));
            }
            final BsonDocument raw = returnNew ? outcome.after() : outcome.before();
            return successResponse(
                    outcome.matched(),
                    outcome.updatedExisting(),
                    outcome.upsertedId(),
                    Projection.apply(raw, projection, query));
        } catch (final DuplicateKeyException exception) {
            return CommandErrors.duplicateKey(exception.getMessage());
        } catch (final Projection.Failure failure) {
            return FindCommandHandler.projectionError(failure);
        } catch (final DocumentValidationException exception) {
            return CommandErrors.documentValidationFailure("Plan executor error during findAndModify", exception);
        } catch (final IllegalArgumentException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }
    }

    static BsonDocument firstMatched(
            final List<BsonDocument> matches, final BsonDocument sort, final CollationSupport.Config collation) {
        if (matches.isEmpty()) {
            return null;
        }
        if (sort == null || sort.isEmpty()) {
            return matches.get(0);
        }

        return DocumentOrder.ofSort(sort, collation).sort(matches).get(0);
    }

    private static BsonDocument successResponse(
            final int n, final boolean updatedExisting, final BsonValue upsertedId, final BsonDocument value) {
        final BsonDocument lastErrorObject = new BsonDocument()
                .append("n", new BsonInt32(n))
                .append("updatedExisting", BsonBoolean.valueOf(updatedExisting));
        if (upsertedId != null) {
            lastErrorObject.append("upserted", upsertedId);
        }

        return new BsonDocument()
                .append("lastErrorObject", lastErrorObject)
                .append("value", value == null ? BsonNull.VALUE : value)
                .append("ok", new BsonDouble(1.0));
    }

    private static BsonDocument removeSuccessResponse(final int n, final BsonDocument value) {
        return new BsonDocument()
                .append("lastErrorObject", new BsonDocument("n", new BsonInt32(n)))
                .append("value", value == null ? BsonNull.VALUE : value)
                .append("ok", new BsonDouble(1.0));
    }

    private static boolean readBoolean(final BsonValue value, final boolean defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        return value.isBoolean() && value.asBoolean().getValue();
    }

    private static String readDatabase(final BsonDocument command) {
        final BsonValue value = command.get("$db");
        if (value == null || !value.isString()) {
            return "test";
        }
        return value.asString().getValue();
    }

    private static String readCollection(final BsonDocument command) {
        final BsonValue canonical = command.get("findAndModify");
        if (canonical != null && canonical.isString()) {
            return canonical.asString().getValue();
        }

        for (final String key : command.keySet()) {
            if (!"findandmodify".equalsIgnoreCase(key)) {
                continue;
            }
            final BsonValue value = command.get(key);
            if (value != null && value.isString()) {
                return value.asString().getValue();
            }
            return null;
        }
        return null;
    }
}
