package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.jongodb.engine.CollationSupport;
import org.jongodb.engine.Projection;
import org.jongodb.engine.QueryMatcher;
import org.jongodb.engine.ServerErrorException;

public final class FindCommandHandler implements CommandHandler {
    private static final Set<String> FIELDS = Set.of(
            "find", "filter", "sort", "projection", "hint", "skip", "limit", "batchSize", "ntoreturn", "singleBatch",
            "comment", "maxTimeMS", "readConcern", "max", "min", "returnKey", "showRecordId", "tailable", "oplogReplay",
            "noCursorTimeout", "awaitData", "allowPartialResults", "collation", "allowDiskUse", "let", "readPreference",
            "writeConcern", "txnNumber", "autocommit", "startTransaction", "lsid", "apiVersion", "apiStrict",
            "apiDeprecationErrors", "maxAwaitTimeMS", "term", "allowSpeculativeMajorityRead");

    private final CommandStore store;
    private final CursorRegistry cursorRegistry;

    public FindCommandHandler(final CommandStore store, final CursorRegistry cursorRegistry) {
        this.store = store;
        this.cursorRegistry = cursorRegistry;
    }

    @Override
    public BsonDocument handle(final BsonDocument command) {
        final String database = readDatabase(command);
        final String collection = readRequiredString(command, "find");
        if (collection == null) {
            return CommandErrors.typeMismatch("find must be a string");
        }

        for (final String field : command.keySet()) {
            if (!FIELDS.contains(field) && !field.startsWith("$")) {
                return CommandErrors.unknownField("FindCommandRequest", field);
            }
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
        final CollationSupport.Config collation = CrudCommandOptionValidator.collationOrSimple(command, "collation");

        final BsonValue filterValue = command.get("filter");
        final BsonDocument filter;
        if (filterValue == null) {
            filter = new BsonDocument();
        } else if (filterValue.isDocument()) {
            filter = filterValue.asDocument();
        } else {
            return CommandErrors.typeMismatch("filter must be a document");
        }

        for (final String option : List.of("returnKey", "showRecordId")) {
            final BsonValue value = command.get(option);
            if (value != null && value.isBoolean() && value.asBoolean().getValue()) {
                return CommandErrors.notImplemented("find option '" + option + "' is not supported");
            }
        }

        final BsonValue sortValue = command.get("sort");
        if (sortValue != null && !sortValue.isDocument()) {
            return CommandErrors.typeMismatch("sort must be a document");
        }
        final BsonDocument sort = sortValue == null ? new BsonDocument() : sortValue.asDocument();

        for (final String option : List.of("min", "max")) {
            final BsonValue bound = command.get(option);
            if (bound == null) {
                continue;
            }
            if (!bound.isDocument()) {
                return CommandErrors.typeMismatch(option + " must be a document");
            }
            if (!bound.asDocument().isEmpty() && !command.containsKey("hint")) {
                return CommandErrors.location(
                        51173, "When using min()/max() a hint of which index to use must be provided");
            }
        }

        final BsonValue skipValue = command.get("skip");
        final Long skip = skipValue == null ? Long.valueOf(0L) : readIntegralLong(skipValue);
        if (skip == null) {
            return CommandErrors.typeMismatch("skip must be an integer");
        }
        if (skip < 0) {
            return CommandErrors.negativeField("skip", skip);
        }

        final BsonValue limitValue = command.get("limit");
        final Long limit = limitValue == null ? Long.valueOf(0L) : readIntegralLong(limitValue);
        if (limit == null) {
            return CommandErrors.typeMismatch("limit must be an integer");
        }
        if (limit < 0) {
            return CommandErrors.negativeField("limit", limit);
        }

        final Projection.Parsed projection;
        final BsonValue projectionValue = command.get("projection");
        if (projectionValue == null) {
            projection = null;
        } else if (!projectionValue.isDocument()) {
            return CommandErrors.typeMismatch("projection must be a document");
        } else {
            try {
                projection = Projection.parse(projectionValue.asDocument());
            } catch (final Projection.Failure failure) {
                return projectionError(failure);
            }
        }

        final boolean tailable = flag(command, "tailable");
        final BsonDocument tailableError = tailableError(database, collection, command, sort);
        if (tailableError != null) {
            return tailableError;
        }

        final List<BsonDocument> projectedDocuments;
        final CappedTail tail;
        try {
            QueryMatcher.validate(EngineBackedCommandStore.toDocument(filter));
            tail = tailable ? new CappedTail(database, collection, filter, collation, projection, command) : null;
            final DocumentOrder order = sort.containsKey("$natural") ? null : DocumentOrder.ofSort(sort, collation);
            final IndexHint hint = order == null
                    ? IndexHint.resolve(store, database, collection, new BsonDocument("hint", sort))
                    : IndexHint.resolve(store, database, collection, command);
            // The store answers a condition on a unique field in that field's order; below $and it scans the collection.
            final BsonDocument scan = filter.isEmpty() || (order != null && !command.containsKey("hint"))
                    ? filter
                    : new BsonDocument("$and", new BsonArray(List.of(filter)));
            final List<BsonDocument> scanned = hint.scanOrder(
                    tail != null ? tail.first() : store.find(database, collection, scan, collation), command.get("min"), command.get("max"), collation);
            final List<BsonDocument> ordered = order == null ? scanned : order.sort(scanned);
            projectedDocuments = applyProjection(skipAndLimit(ordered, skip, limit), projection, filter);
        } catch (final Projection.Failure failure) {
            return projectionError(failure);
        } catch (final IllegalArgumentException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }

        final BsonValue batchSizeValue = command.get("batchSize");
        int batchSize = projectedDocuments.size();
        if (batchSizeValue != null) {
            final Long parsedBatchSize = readIntegralLong(batchSizeValue);
            if (parsedBatchSize == null) {
                return CommandErrors.typeMismatch("batchSize must be an integer");
            }
            if (parsedBatchSize < 0 || parsedBatchSize > Integer.MAX_VALUE) {
                return CommandErrors.negativeField("batchSize", parsedBatchSize);
            }
            batchSize = parsedBatchSize.intValue();
        }

        final String namespace = database + "." + collection;
        final CursorRegistry.FindRegistration registration = tail == null || tail.lastId == null
                ? cursorRegistry.openCursor(namespace, projectedDocuments, batchSize)
                : cursorRegistry.openTailable(namespace, projectedDocuments, batchSize, tail);
        final BsonArray firstBatch = new BsonArray();
        for (final BsonDocument foundDocument : registration.firstBatch()) {
            firstBatch.add(foundDocument);
        }

        final BsonDocument cursor = new BsonDocument()
                .append("id", new BsonInt64(registration.cursorId()))
                .append("ns", new BsonString(database + "." + collection))
                .append("firstBatch", firstBatch);

        return new BsonDocument()
                .append("cursor", cursor)
                .append("ok", new BsonDouble(1.0));
    }

    private static boolean flag(final BsonDocument command, final String option) {
        return command.isBoolean(option) && command.getBoolean(option).getValue();
    }

    private BsonDocument tailableError(
            final String database, final String collection, final BsonDocument command, final BsonDocument sort) {
        if (!flag(command, "tailable")) {
            return flag(command, "awaitData")
                    ? CommandErrors.failedToParse("Cannot set 'awaitData' without also setting 'tailable'")
                    : null;
        }
        if (flag(command, "singleBatch")) {
            return CommandErrors.badValue("cannot use tailable option with the 'singleBatch' option");
        }
        if (!sort.isEmpty() && !(sort.isNumber("$natural") && sort.getNumber("$natural").intValue() == 1)) {
            return CommandErrors.badValue("cannot use tailable option with a sort other than {$natural: 1}");
        }
        final CommandStore.CollectionOptions options = store.collectionOptions(database, collection);
        return options != null && !options.isCapped()
                ? CommandErrors.badValue("error processing query: ns=" + database + "." + collection
                        + " tailable cursor requested on non capped collection")
                : null;
    }

    /** Continues after the newest document seen so far; capped collections only append and drop their oldest. */
    private final class CappedTail implements CursorRegistry.Tail {
        private final String database;
        private final String collection;
        private final BsonDocument filter;
        private final CollationSupport.Config collation;
        private final Projection.Parsed projection;
        private final boolean awaitsData;
        private BsonValue lastId;

        private CappedTail(
                final String database,
                final String collection,
                final BsonDocument filter,
                final CollationSupport.Config collation,
                final Projection.Parsed projection,
                final BsonDocument command) {
            this.database = database;
            this.collection = collection;
            this.filter = filter.clone();
            this.collation = collation;
            this.projection = projection;
            this.awaitsData = flag(command, "awaitData");
        }

        /** The documents there are now. One read serves both them and the position, so no insert falls in between. */
        private List<BsonDocument> first() {
            return matching(store.find(database, collection, new BsonDocument()));
        }

        @Override
        public boolean awaitsData() {
            return awaitsData;
        }

        @Override
        public List<BsonDocument> next() {
            if (store.collectionOptions(database, collection) == null) {
                throw ServerErrorException.of(175, "QueryPlanKilled", "collection dropped");
            }
            final List<BsonDocument> stored = store.find(database, collection, new BsonDocument());
            int position = stored.size() - 1;
            while (position >= 0 && !stored.get(position).get("_id").equals(lastId)) {
                position--;
            }
            if (position < 0) {
                throw ServerErrorException.of(
                        136,
                        "CappedPositionLost",
                        "Executor error during getMore :: caused by :: CollectionScan died due to failure to restore"
                                + " tailable cursor position.");
            }
            return applyProjection(matching(stored.subList(position + 1, stored.size())), projection, filter);
        }

        private List<BsonDocument> matching(final List<BsonDocument> read) {
            final List<BsonDocument> matching = new ArrayList<>();
            for (final BsonDocument added : read) {
                lastId = added.get("_id");
                if (QueryMatcher.matches(
                        EngineBackedCommandStore.toDocument(added), EngineBackedCommandStore.toDocument(filter), collation)) {
                    matching.add(added);
                }
            }
            return matching;
        }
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

    private static List<BsonDocument> skipAndLimit(
            final List<BsonDocument> documents, final long skip, final long limit) {
        final int from = (int) Math.min(skip, documents.size());
        final int to = limit == 0 ? documents.size() : (int) Math.min(from + limit, documents.size());
        return documents.subList(from, to);
    }

    private static List<BsonDocument> applyProjection(
            final List<BsonDocument> documents, final Projection.Parsed projection, final BsonDocument filter) {
        if (projection == null) {
            return documents;
        }
        final List<BsonDocument> projected = new ArrayList<>(documents.size());
        for (final BsonDocument document : documents) {
            projected.add(Projection.apply(document, projection, filter));
        }
        return projected;
    }

    static BsonDocument projectionError(final Projection.Failure failure) {
        return new BsonDocument()
                .append("ok", new BsonDouble(0.0))
                .append("errmsg", new BsonString(failure.getMessage()))
                .append("code", new BsonInt32(failure.code()))
                .append("codeName", new BsonString(failure.codeName()));
    }
}
