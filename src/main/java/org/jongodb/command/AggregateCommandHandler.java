package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.jongodb.engine.CollationSupport;
import org.jongodb.engine.DocumentValidationException;
import org.jongodb.engine.DuplicateKeyException;

public final class AggregateCommandHandler implements CommandHandler {
    private static final java.util.Set<String> DATABASE_STAGES =
            java.util.Set.of("$currentOp", "$listLocalSessions", "$listSessions");

    /** Stands in for the collection name of {@code aggregate: 1}. */
    static final String COLLECTIONLESS = "$cmd.aggregate";

    private final CommandStore store;
    private final CursorRegistry cursorRegistry;
    private final ChangeStreamCursors changeStreams;

    public AggregateCommandHandler(final CommandStore store, final CursorRegistry cursorRegistry) {
        this(store, cursorRegistry, null);
    }

    AggregateCommandHandler(
            final CommandStore store, final CursorRegistry cursorRegistry, final ChangeStreamCursors changeStreams) {
        this.store = store;
        this.cursorRegistry = cursorRegistry;
        this.changeStreams = changeStreams;
    }

    @Override
    public BsonDocument handle(final BsonDocument command) {
        final String database = readDatabase(command);
        if (changeStreams != null && ChangeStreamCursors.isChangeStream(command)) {
            return changeStreams.open(database, command);
        }
        final BsonValue target = command.get("aggregate");
        final boolean collectionless = target != null && target.isNumber() && target.asNumber().intValue() == 1;
        if (collectionless && !"$documents".equals(firstStageName(command))) {
            return databaseAggregate(database, command);
        }
        if (!collectionless && "$documents".equals(firstStageName(command))) {
            return CommandErrors.invalidNamespace("'$documents' can only be run with {aggregate: 1}");
        }
        final String collection = collectionless ? COLLECTIONLESS : readRequiredString(command, "aggregate");
        if (collection == null) {
            return CommandErrors.typeMismatch("aggregate must be a string");
        }

        BsonDocument optionError = CrudCommandOptionValidator.validateReadConcern(command);
        if (optionError != null) {
            return optionError;
        }
        optionError = CrudCommandOptionValidator.validateHint(command, "hint");
        if (optionError != null) {
            return optionError;
        }
        optionError = CrudCommandOptionValidator.validateCollation(command, "collation");
        if (optionError != null) {
            return optionError;
        }
        optionError = CrudCommandOptionValidator.validateBypassDocumentValidation(command, "aggregate");
        if (optionError != null) {
            return optionError;
        }
        final CollationSupport.Config collation = CrudCommandOptionValidator.collationOrSimple(command, "collation");

        final BsonValue pipelineValue = command.get("pipeline");
        if (pipelineValue == null || !pipelineValue.isArray()) {
            return CommandErrors.typeMismatch("pipeline must be an array");
        }

        final List<BsonDocument> pipeline = new ArrayList<>();
        for (final BsonValue stageValue : pipelineValue.asArray()) {
            if (!stageValue.isDocument()) {
                return CommandErrors.typeMismatch("all entries in pipeline must be BSON documents");
            }
            pipeline.add(stageValue.asDocument());
        }

        int batchSize = Integer.MAX_VALUE;
        final BsonValue cursorValue = command.get("cursor");
        if (cursorValue != null) {
            if (!cursorValue.isDocument()) {
                return CommandErrors.typeMismatch("cursor must be a document");
            }
            final BsonValue batchSizeValue = cursorValue.asDocument().get("batchSize");
            if (batchSizeValue != null) {
                final Long parsedBatchSize = readIntegralLong(batchSizeValue);
                if (parsedBatchSize == null) {
                    return CommandErrors.typeMismatch("cursor.batchSize must be an integer");
                }
                if (parsedBatchSize < 0 || parsedBatchSize > Integer.MAX_VALUE) {
                    return CommandErrors.badValue("cursor.batchSize must be a non-negative integer");
                }
                batchSize = parsedBatchSize.intValue();
            }
        }

        final List<BsonDocument> aggregatedDocuments;
        try {
            IndexHint.resolve(store, database, collection, command);
            final CommandStore writeStore = CrudCommandOptionValidator.writeStore(store, command);
            final String firstStage = pipeline.isEmpty() ? null : pipeline.get(0).getFirstKey();
            if ("$collStats".equals(firstStage) || "$indexStats".equals(firstStage)) {
                final BsonValue options = pipeline.get(0).get(firstStage);
                final boolean collStats = "$collStats".equals(firstStage);
                final BsonDocument error = collStats
                        ? collStatsError(database, collection, options)
                        : indexStatsError(options);
                if (error != null) {
                    return error;
                }
                final List<BsonDocument> reported = collStats
                        ? collStatsDocuments(database, collection, options)
                        : indexStatsDocuments(database, collection);
                // The report becomes the input of the remaining stages.
                pipeline.set(0, new BsonDocument(
                        "$documents", new BsonDocument("$literal", new BsonArray(reported))));
                aggregatedDocuments = writeStore.aggregate(database, COLLECTIONLESS, List.copyOf(pipeline), collation);
            } else {
                aggregatedDocuments = writeStore.aggregate(database, collection, List.copyOf(pipeline), collation);
            }
        } catch (final DocumentValidationException exception) {
            return CommandErrors.documentValidationFailure("PlanExecutor error during aggregation", exception);
        } catch (final DuplicateKeyException exception) {
            return CommandErrors.duplicateKey("PlanExecutor error during aggregation", exception);
        } catch (final IllegalArgumentException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }

        if (batchSize == Integer.MAX_VALUE) {
            batchSize = aggregatedDocuments.size();
        }

        final String namespace = database + "." + collection;
        final CursorRegistry.FindRegistration registration =
                cursorRegistry.openCursor(namespace, aggregatedDocuments, batchSize);

        final BsonArray firstBatch = new BsonArray();
        for (final BsonDocument document : registration.firstBatch()) {
            firstBatch.add(document);
        }

        final BsonDocument cursor = new BsonDocument()
                .append("id", new BsonInt64(registration.cursorId()))
                .append("ns", new BsonString(namespace))
                .append("firstBatch", firstBatch);

        return new BsonDocument()
                .append("cursor", cursor)
                .append("ok", new BsonDouble(1.0));
    }

    /**
     * Database-level {@code aggregate: 1}. Only the introspection stages are known; none of them has anything to
     * report because operations finish synchronously and sessions are not tracked beyond transactions.
     */
    private BsonDocument databaseAggregate(final String database, final BsonDocument command) {
        final BsonValue pipelineValue = command.get("pipeline");
        if (pipelineValue == null || !pipelineValue.isArray()) {
            return CommandErrors.typeMismatch("pipeline must be an array");
        }
        if (pipelineValue.asArray().isEmpty()) {
            return CommandErrors.invalidNamespace("{aggregate: 1} is not valid for an empty pipeline.");
        }
        final String stage = firstStageName(command);
        if (stage == null || !DATABASE_STAGES.contains(stage)) {
            return CommandErrors.invalidNamespace(
                    "{aggregate: 1} is not valid for '" + stage + "'; a collection is required.");
        }
        final String namespace = database + ".$cmd.aggregate";
        final CursorRegistry.FindRegistration registration = cursorRegistry.openCursor(namespace, List.of(), 0);
        return new BsonDocument()
                .append("cursor", new BsonDocument()
                        .append("id", new BsonInt64(registration.cursorId()))
                        .append("ns", new BsonString(namespace))
                        .append("firstBatch", new BsonArray()))
                .append("ok", new BsonDouble(1.0));
    }

    private static String firstStageName(final BsonDocument command) {
        final BsonValue pipeline = command.get("pipeline");
        if (pipeline == null || !pipeline.isArray() || pipeline.asArray().isEmpty()) {
            return null;
        }
        final BsonValue first = pipeline.asArray().get(0);
        return first.isDocument() && !first.asDocument().isEmpty() ? first.asDocument().getFirstKey() : null;
    }

    private static BsonDocument indexStatsError(final BsonValue options) {
        return options.isDocument() && options.asDocument().isEmpty()
                ? null
                : CommandErrors.badValue("The $indexStats stage specification must be an empty object");
    }

    private List<BsonDocument> indexStatsDocuments(final String database, final String collection) {
        final BsonDateTime since = new BsonDateTime(System.currentTimeMillis());
        final List<BsonDocument> reported = new ArrayList<>();
        for (final CommandStore.IndexMetadata index : store.listIndexes(database, collection)) {
            final BsonDocument spec = new BsonDocument("v", new BsonInt32(2))
                    .append("key", index.key())
                    .append("name", new BsonString(index.name()));
            if (index.unique() && !"_id_".equals(index.name())) {
                spec.append("unique", BsonBoolean.TRUE);
            }
            if (index.sparse()) {
                spec.append("sparse", BsonBoolean.TRUE);
            }
            if (index.partialFilterExpression() != null) {
                spec.append("partialFilterExpression", index.partialFilterExpression());
            }
            if (index.collation() != null) {
                spec.append("collation", index.collation());
            }
            if (index.expireAfterSeconds() != null) {
                spec.append("expireAfterSeconds", new BsonInt64(index.expireAfterSeconds()));
            }
            // Queries do not use indexes here, so the usage counter stays at zero.
            reported.add(new BsonDocument("name", new BsonString(index.name()))
                    .append("key", index.key())
                    .append("host", new BsonString("localhost:27017"))
                    .append("accesses", new BsonDocument("ops", new BsonInt64(0)).append("since", since))
                    .append("spec", spec));
        }
        return reported;
    }

    private BsonDocument collStatsError(final String database, final String collection, final BsonValue options) {
        if (!options.isDocument()) {
            return CommandErrors.typeMismatch("$collStats must take a nested object");
        }
        for (final String option : options.asDocument().keySet()) {
            if (!"count".equals(option) && !"storageStats".equals(option)) {
                return CommandErrors.notImplemented("$collStats option is not supported: " + option);
            }
        }
        if (!AdminCommandSupport.collectionExists(store, database, collection)) {
            return CommandErrors.namespaceNotFound(database + "." + collection);
        }
        return null;
    }

    private List<BsonDocument> collStatsDocuments(final String database, final String collection, final BsonValue options) {
        final BsonDocument spec = options.isDocument() ? options.asDocument() : new BsonDocument();
        final BsonDocument stats = AdminCommandSupport.collectionStats(store, database, collection, 1.0);
        final BsonDocument result = new BsonDocument()
                .append("ns", new BsonString(database + "." + collection))
                .append("localTime", new BsonDateTime(System.currentTimeMillis()));
        if (spec.containsKey("count")) {
            result.append("count", stats.get("count"));
        }
        if (spec.containsKey("storageStats")) {
            final double scale = spec.get("storageStats").isDocument()
                    ? AdminCommandSupport.scale(spec.getDocument("storageStats").get("scale"))
                    : 1.0;
            final BsonDocument storage = AdminCommandSupport.collectionStats(store, database, collection, scale);
            storage.remove("ns");
            result.append("storageStats", storage);
        }
        return List.of(result);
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

    private static Long readIntegralLong(final BsonValue value) {
        if (value.isInt32()) {
            return (long) value.asInt32().getValue();
        }
        if (value.isInt64()) {
            return value.asInt64().getValue();
        }
        if (value.isDouble()) {
            final double doubleValue = value.asDouble().getValue();
            if (!Double.isFinite(doubleValue) || Math.rint(doubleValue) != doubleValue) {
                return null;
            }
            if (doubleValue < Long.MIN_VALUE || doubleValue > Long.MAX_VALUE) {
                return null;
            }
            return (long) doubleValue;
        }
        return null;
    }
}
