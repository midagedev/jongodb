package org.jongodb.command;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.bson.BsonObjectId;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.jongodb.engine.AggregationPipeline;
import org.jongodb.engine.CollationSupport;
import org.jongodb.engine.CollectionStore;
import org.jongodb.engine.CommandVariables;
import org.jongodb.engine.DeleteManyResult;
import org.jongodb.engine.EngineStore;
import org.jongodb.engine.InMemoryCollectionStore;
import org.jongodb.engine.InMemoryEngineStore;
import org.jongodb.engine.MergeStage;
import org.jongodb.engine.Namespace;
import org.jongodb.engine.QueryMatcher;
import org.jongodb.engine.ServerErrorException;
import org.jongodb.engine.UnsupportedFeatureException;
import org.jongodb.engine.UpdateManyResult;

/**
 * Bridges command handlers (BSON documents) with the engine store (Document API).
 */
public final class EngineBackedCommandStore implements CommandStore {
    private static final DocumentCodec DOCUMENT_CODEC = new DocumentCodec();
    private static final DecoderContext DECODER_CONTEXT = DecoderContext.builder().build();
    private static final CodecRegistry DOCUMENT_CODEC_REGISTRY = CodecRegistries.fromCodecs(DOCUMENT_CODEC);

    private final EngineStore engineStore;
    private final InMemoryEngineStore transactionBaselineSnapshot;
    private final boolean bypassDocumentValidation;

    public EngineBackedCommandStore(final EngineStore engineStore) {
        this(engineStore, null, false);
    }

    private EngineBackedCommandStore(
            final EngineStore engineStore,
            final InMemoryEngineStore transactionBaselineSnapshot,
            final boolean bypassDocumentValidation) {
        this.engineStore = Objects.requireNonNull(engineStore, "engineStore");
        this.transactionBaselineSnapshot = transactionBaselineSnapshot;
        this.bypassDocumentValidation = bypassDocumentValidation;
    }

    @Override
    public CommandStore withoutDocumentValidation() {
        return new EngineBackedCommandStore(engineStore, transactionBaselineSnapshot, true);
    }

    @Override
    public InMemoryEngineStore liveEngine() {
        return transactionBaselineSnapshot == null && engineStore instanceof InMemoryEngineStore inMemoryEngineStore
                ? inMemoryEngineStore
                : null;
    }

    @Override
    public org.jongodb.engine.ChangeEventLog changeEventLog() {
        return engineStore instanceof InMemoryEngineStore inMemoryEngineStore
                ? inMemoryEngineStore.changeEventLog()
                : null;
    }

    @Override
    public CommandStore snapshotForTransaction() {
        if (!(engineStore instanceof InMemoryEngineStore inMemoryEngineStore)) {
            throw new IllegalStateException("transaction snapshots require InMemoryEngineStore");
        }
        final InMemoryEngineStore baselineSnapshot = inMemoryEngineStore.snapshot();
        return new CopyOnWriteTransactionCommandStore(baselineSnapshot);
    }

    @Override
    public void publishTransactionSnapshot(final CommandStore snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        if (!(engineStore instanceof InMemoryEngineStore inMemoryEngineStore)) {
            throw new IllegalStateException("transaction publish requires InMemoryEngineStore");
        }
        if (!(snapshot instanceof EngineBackedCommandStore engineSnapshot)
                || !(engineSnapshot.engineStore instanceof InMemoryEngineStore inMemorySnapshot)) {
            if (snapshot instanceof CopyOnWriteTransactionCommandStore copyOnWriteSnapshot) {
                inMemoryEngineStore.mergeTransactionSnapshot(
                        copyOnWriteSnapshot.baselineSnapshot(),
                        copyOnWriteSnapshot.transactionSnapshot());
                return;
            }
            throw new IllegalArgumentException("snapshot must be an EngineBackedCommandStore backed by InMemoryEngineStore");
        }
        if (engineSnapshot.transactionBaselineSnapshot != null) {
            inMemoryEngineStore.mergeTransactionSnapshot(engineSnapshot.transactionBaselineSnapshot, inMemorySnapshot);
            return;
        }
        inMemoryEngineStore.replaceWith(inMemorySnapshot);
    }

    @Override
    public void reset() {
        if (!(engineStore instanceof InMemoryEngineStore inMemoryEngineStore)) {
            throw new IllegalStateException("reset requires InMemoryEngineStore");
        }
        inMemoryEngineStore.replaceWith(new InMemoryEngineStore());
    }

    @Override
    public int insert(final String database, final String collection, final List<BsonDocument> documents) {
        Objects.requireNonNull(documents, "documents");
        final CollectionStore collectionStore = engineStore.collection(database, collection);

        final List<Document> converted = new ArrayList<>(documents.size());
        for (final BsonDocument document : documents) {
            converted.add(toDocument(Objects.requireNonNull(document, "documents entries must not be null")));
        }

        collectionStore.insertMany(converted, bypassDocumentValidation);
        return converted.size();
    }

    @Override
    public List<CollectionMetadata> listCollections(final String database) {
        final List<String> collectionNames = engineStore.listCollectionNames(database);
        final List<CollectionMetadata> converted = new ArrayList<>(collectionNames.size());
        for (final String collectionName : collectionNames) {
            final CollectionStore store = engineStore.existingCollection(Namespace.of(database, collectionName));
            converted.add(new CollectionMetadata(
                    collectionName,
                    store == null ? CollectionOptions.NONE : toCommandOptions(store.options())));
        }
        return List.copyOf(converted);
    }

    @Override
    public DropCollectionResult dropCollection(final String database, final String collection) {
        final int nIndexesWas = engineStore.collectionExists(database, collection)
                ? engineStore.collection(database, collection).listIndexes().size()
                : 0;
        return new DropCollectionResult(engineStore.dropCollection(database, collection), nIndexesWas);
    }

    @Override
    public int dropDatabase(final String database) {
        return engineStore.dropDatabase(database);
    }

    @Override
    public List<String> listDatabaseNames() {
        return engineStore.listDatabaseNames();
    }

    @Override
    public boolean createCollection(
            final String database, final String collection, final CollectionOptions validation) {
        return engineStore.createCollection(database, collection, toEngineOptions(validation));
    }

    @Override
    public CollectionOptions collectionOptions(final String database, final String collection) {
        final CollectionStore store = engineStore.existingCollection(Namespace.of(database, collection));
        return store == null ? null : toCommandOptions(store.options());
    }

    @Override
    public void modifyOptions(final String database, final String collection, final CollectionOptions changes) {
        engineStore.collection(database, collection).modifyOptions(toEngineOptions(changes));
    }

    private static CollectionStore.CollectionOptions toEngineOptions(final CollectionOptions options) {
        return new CollectionStore.CollectionOptions(
                options.validator() == null ? null : toDocument(options.validator()),
                options.validationLevel(),
                options.validationAction(),
                toDocument(options.storage()));
    }

    private static CollectionOptions toCommandOptions(final CollectionStore.CollectionOptions options) {
        return new CollectionOptions(
                options.validator() == null ? null : toBsonDocument(options.validator()),
                options.validationLevel(),
                options.validationAction(),
                toBsonDocument(options.storage()));
    }

    @Override
    public void dropIndexes(final String database, final String collection, final List<String> names) {
        engineStore.collection(database, collection).dropIndexes(names);
    }

    @Override
    public Long modifyIndexTtl(
            final String database, final String collection, final String indexName, final Long expireAfterSeconds) {
        return engineStore.collection(database, collection).modifyIndexTtl(indexName, expireAfterSeconds);
    }

    @Override
    public void renameCollection(
            final String fromDatabase,
            final String fromCollection,
            final String toDatabase,
            final String toCollection,
            final boolean dropTarget) {
        engineStore.renameCollection(fromDatabase, fromCollection, toDatabase, toCollection, dropTarget);
    }

    @Override
    public List<BsonDocument> find(final String database, final String collection, final BsonDocument filter) {
        return find(database, collection, filter, CollationSupport.Config.simple());
    }

    @Override
    public List<BsonDocument> find(
            final String database,
            final String collection,
            final BsonDocument filter,
            final CollationSupport.Config collation) {
        final CollectionStore collectionStore = engineStore.existingCollection(Namespace.of(database, collection));
        final Document convertedFilter = toDocumentOrEmpty(filter);
        if (collectionStore == null) {
            QueryMatcher.validate(convertedFilter);
            return List.of();
        }
        final List<Document> foundDocuments;
        if (collectionStore.options().viewOn() == null) {
            foundDocuments = collectionStore.scan(convertedFilter, collation);
        } else {
            QueryMatcher.validate(convertedFilter);
            foundDocuments = new ArrayList<>();
            for (final Document document : scanIfExists(database, collection)) {
                if (QueryMatcher.matches(document, convertedFilter, collation)) {
                    foundDocuments.add(document);
                }
            }
        }

        final List<BsonDocument> converted = new ArrayList<>(foundDocuments.size());
        for (final Document document : foundDocuments) {
            converted.add(toBsonDocument(document));
        }
        return List.copyOf(converted);
    }

    @Override
    public List<BsonDocument> aggregate(
            final String database, final String collection, final List<BsonDocument> pipeline) {
        return aggregate(database, collection, pipeline, CollationSupport.Config.simple());
    }

    @Override
    public List<BsonDocument> aggregate(
            final String database,
            final String collection,
            final List<BsonDocument> pipeline,
            final CollationSupport.Config collation) {
        Objects.requireNonNull(pipeline, "pipeline");

        final List<Document> convertedPipeline = new ArrayList<>(pipeline.size());
        for (final BsonDocument stage : pipeline) {
            convertedPipeline.add(toDocument(Objects.requireNonNull(stage, "pipeline entries must not be null")));
        }
        final TerminalWriteStagePlan writeStagePlan = resolveTerminalWriteStagePlan(List.copyOf(convertedPipeline));

        final List<Document> stages = writeStagePlan.pipelineWithoutTerminalWrite();
        final AggregationPipeline.CollectionResolver resolver = foreign -> scanIfExists(database, foreign);
        final List<Document> aggregatedDocuments = AggregateCommandHandler.COLLECTIONLESS.equals(collection)
                ? AggregationPipeline.executeWithoutCollection(stages, resolver, collation)
                : AggregationPipeline.execute(source(database, collection, stages, collation), stages, resolver, collation);
        if (writeStagePlan.target() != null) {
            final MergeStage.Target target = writeStagePlan.target();
            final String targetDatabase = target.database() == null ? database : target.database();
            final CollectionStore output = engineStore.collection(targetDatabase, target.collection());
            if (output.options().viewOn() != null) {
                throw ServerErrorException.of(
                        166,
                        "CommandNotSupportedOnView",
                        "Namespace " + targetDatabase + "." + target.collection() + " is a view, not a collection");
            }
            if (writeStagePlan.merge() == null && output.options().capped()) {
                throw ServerErrorException.location(
                        17152,
                        "namespace '" + targetDatabase + "." + target.collection()
                                + "' is capped so it can't be used for $out");
            }
            if (writeStagePlan.merge() != null) {
                output.merge(aggregatedDocuments, writeStagePlan.merge(), bypassDocumentValidation);
            } else {
                output.replaceAll(aggregatedDocuments, bypassDocumentValidation);
            }
            return List.of();
        }
        final List<BsonDocument> converted = new ArrayList<>(aggregatedDocuments.size());
        for (final Document document : aggregatedDocuments) {
            converted.add(toBsonDocument(document));
        }
        return List.copyOf(converted);
    }

    /** The input of a pipeline, without documents that its leading {@code $match} excludes by a unique index. */
    private Iterable<Document> source(
            final String database,
            final String collection,
            final List<Document> stages,
            final CollationSupport.Config collation) {
        final CollectionStore existing = engineStore.existingCollection(Namespace.of(database, collection));
        if (existing != null
                && existing.options().viewOn() == null
                && !stages.isEmpty()
                && stages.get(0).get("$match") instanceof Document filter) {
            return existing.scanCandidates(filter, collation);
        }
        return scanIfExists(database, collection);
    }

    private Iterable<Document> scanIfExists(final String database, final String collection) {
        final CollectionStore existing = engineStore.existingCollection(Namespace.of(database, collection));
        if (existing == null) {
            return List.of();
        }
        final CollectionStore.CollectionOptions options = existing.options();
        return options.viewOn() == null
                ? existing.scanAll()
                : AggregationPipeline.execute(
                        scanIfExists(database, options.viewOn()),
                        options.storage().getList("pipeline", Document.class, List.of()),
                        foreign -> scanIfExists(database, foreign),
                        CollationSupport.Config.fromDocument((Document) options.storage().get("collation")));
    }

    @Override
    public CreateIndexesResult createIndexes(
            final String database, final String collection, final List<IndexRequest> indexes) {
        Objects.requireNonNull(indexes, "indexes");
        final boolean existedBefore = engineStore.collectionExists(database, collection);
        final CollectionStore collectionStore = engineStore.collection(database, collection);

        final List<CollectionStore.IndexDefinition> converted = new ArrayList<>(indexes.size());
        for (final IndexRequest index : indexes) {
            Objects.requireNonNull(index, "indexes entries must not be null");
            converted.add(new CollectionStore.IndexDefinition(
                    Objects.requireNonNull(index.name(), "index name"),
                    toDocument(Objects.requireNonNull(index.key(), "index key")),
                    index.unique(),
                    index.sparse(),
                    index.partialFilterExpression() == null ? null : toDocument(index.partialFilterExpression()),
                    index.collation() == null ? null : toDocument(index.collation()),
                    index.expireAfterSeconds(),
                    index.options() == null ? null : toDocument(index.options())));
        }

        try {
            final CollectionStore.CreateIndexesResult result = collectionStore.createIndexes(List.copyOf(converted));
            return new CreateIndexesResult(result.numIndexesBefore(), result.numIndexesAfter(), !existedBefore);
        } catch (final IllegalArgumentException | InMemoryCollectionStore.IndexConflictException exception) {
            if (!existedBefore) {
                engineStore.dropCollection(database, collection);
            }
            throw exception;
        }
    }

    @Override
    public List<IndexMetadata> listIndexes(final String database, final String collection) {
        final CollectionStore collectionStore = engineStore.existingCollection(Namespace.of(database, collection));
        if (collectionStore == null) {
            return List.of();
        }
        final List<CollectionStore.IndexDefinition> indexes = collectionStore.listIndexes();
        final List<IndexMetadata> converted = new ArrayList<>(indexes.size());
        for (final CollectionStore.IndexDefinition index : indexes) {
            converted.add(new IndexMetadata(
                    index.name(),
                    toBsonDocument(index.key()),
                    index.unique(),
                    index.sparse(),
                    index.partialFilterExpression() == null ? null : toBsonDocument(index.partialFilterExpression()),
                    index.collation() == null ? null : toBsonDocument(index.collation()),
                    index.expireAfterSeconds(),
                    index.options() == null ? null : toBsonDocument(index.options())));
        }
        return List.copyOf(converted);
    }

    @Override
    public FindAndModifyOutcome findAndModify(
            final String database, final String collection, final FindAndModifyRequest request) {
        Objects.requireNonNull(request, "request");
        if (request.remove()) {
            final CollectionStore existing = engineStore.existingCollection(Namespace.of(database, collection));
            if (existing == null) {
                return FindAndModifyOutcome.removed(null);
            }
            if (existing instanceof InMemoryCollectionStore memory) {
                return findAndModifyRemove(memory, request);
            }
            return CommandStore.super.findAndModify(database, collection, request);
        }

        final CollectionStore target = request.upsert()
                ? engineStore.collection(database, collection)
                : engineStore.existingCollection(Namespace.of(database, collection));
        if (target == null) {
            validateUpdate(request);
            return FindAndModifyOutcome.miss();
        }
        if (target instanceof InMemoryCollectionStore memory) {
            return findAndModifyUpdate(memory, request);
        }
        return CommandStore.super.findAndModify(database, collection, request);
    }

    @Override
    public UpdateResult update(final String database, final String collection, final List<UpdateRequest> updates) {
        Objects.requireNonNull(updates, "updates");

        int matchedCount = 0;
        int modifiedCount = 0;
        final List<Upserted> upserted = new ArrayList<>();
        for (int index = 0; index < updates.size(); index++) {
            final UpdateRequest updateRequest = updates.get(index);
            final CollectionStore collectionStore = updateRequest.upsert()
                    ? engineStore.collection(database, collection)
                    : existingOrEmpty(database, collection);
            final Document query = toDocument(Objects.requireNonNull(updateRequest.query(), "query"));
            final List<Document> arrayFilters = new ArrayList<>(updateRequest.arrayFilters().size());
            for (final BsonDocument arrayFilter : updateRequest.arrayFilters()) {
                arrayFilters.add(toDocument(Objects.requireNonNull(arrayFilter, "arrayFilters entries must not be null")));
            }

            final CollectionStore.WriteOptions options = new CollectionStore.WriteOptions(
                    List.copyOf(arrayFilters), updateRequest.collation(), null, bypassDocumentValidation);

            final UpdateManyResult result;
            if (updateRequest.updatePipeline() != null) {
                final List<Document> pipeline = new ArrayList<>(updateRequest.updatePipeline().size());
                for (final BsonValue stageValue : updateRequest.updatePipeline()) {
                    pipeline.add(toDocument(stageValue.asDocument()));
                }
                final Document constants =
                        updateRequest.constants() == null ? new Document() : toDocument(updateRequest.constants());
                result = CommandVariables.withConstants(constants, () -> collectionStore.updatePipeline(
                        query, List.copyOf(pipeline), updateRequest.multi(), updateRequest.upsert(), options));
            } else {
                final Document update = toDocument(Objects.requireNonNull(updateRequest.update(), "update"));
                result = collectionStore.update(
                        query, update, updateRequest.multi(), updateRequest.upsert(), options);
            }
            matchedCount += toBoundedInt(result.matchedCount());
            modifiedCount += toBoundedInt(result.modifiedCount());
            if (result.upserted()) {
                upserted.add(new Upserted(index, toBsonValue(result.upsertedId())));
            }
        }
        return new UpdateResult(matchedCount, modifiedCount, List.copyOf(upserted));
    }

    @Override
    public int delete(final String database, final String collection, final List<DeleteRequest> deletes) {
        Objects.requireNonNull(deletes, "deletes");
        final CollectionStore collectionStore = existingOrEmpty(database, collection);

        int deletedCount = 0;
        for (final DeleteRequest deleteRequest : deletes) {
            final Document query = toDocumentOrEmpty(Objects.requireNonNull(deleteRequest.query(), "query"));
            if (deleteRequest.limit() == 0) {
                final DeleteManyResult result = collectionStore.deleteMany(query, deleteRequest.collation());
                deletedCount += toBoundedInt(result.deletedCount());
                continue;
            }

            final Document firstMatch = firstMatch(collectionStore, query, deleteRequest.collation());
            if (firstMatch == null) {
                continue;
            }
            final Document oneFilter = oneDocumentFilter(firstMatch);
            final DeleteManyResult oneResult = collectionStore.deleteMany(oneFilter);
            deletedCount += Math.min(1, toBoundedInt(oneResult.deletedCount()));
        }
        return deletedCount;
    }

    /** Writes that match nothing must not create the collection, but still check the filter and the update. */
    private CollectionStore existingOrEmpty(final String database, final String collection) {
        final CollectionStore existing = engineStore.existingCollection(Namespace.of(database, collection));
        return existing == null ? new InMemoryEngineStore().collection(database, collection) : existing;
    }

    private FindAndModifyOutcome findAndModifyUpdate(
            final InMemoryCollectionStore memory, final FindAndModifyRequest request) {
        return memory.inLock(() -> {
            final CollationSupport.Config collation = request.collation();
            final Document query = toDocument(Objects.requireNonNull(request.query(), "query"));
            if (request.upsert()) {
                InMemoryCollectionStore.validateUpsertQuery(query);
            }
            final List<BsonDocument> matches = toBsonDocuments(memory.find(query, collation));
            final BsonDocument selected =
                    FindAndModifyCommandHandler.firstMatched(matches, request.sort(), collation);
            if (selected == null) {
                if (!request.upsert()) {
                    validateUpdate(request);
                    return FindAndModifyOutcome.miss();
                }
                final UpdateManyResult upserted = applyStoredUpdate(memory, request, query, query, true);
                final BsonValue upsertedId = upserted.upserted() ? toBsonValue(upserted.upsertedId()) : null;
                final BsonDocument after = upserted.upserted()
                        ? firstBson(memory.find(new Document("_id", upserted.upsertedId()), collation))
                        : firstBson(memory.find(query, collation));
                return new FindAndModifyOutcome(null, after, upsertedId == null ? 0 : 1, false, upsertedId);
            }

            final Document oneFilter = oneDocumentFilter(toDocument(selected));
            final UpdateManyResult updated = applyStoredUpdate(memory, request, oneFilter, query, false);
            final BsonDocument after = firstBson(memory.find(oneFilter, CollationSupport.Config.simple()));
            final int matched = updated.matchedCount() > 0 ? 1 : 0;
            return new FindAndModifyOutcome(selected, after, matched, matched > 0, null);
        });
    }

    private FindAndModifyOutcome findAndModifyRemove(
            final InMemoryCollectionStore memory, final FindAndModifyRequest request) {
        return memory.inLock(() -> {
            final CollationSupport.Config collation = request.collation();
            final Document query = toDocumentOrEmpty(Objects.requireNonNull(request.query(), "query"));
            final List<BsonDocument> matches = toBsonDocuments(memory.find(query, collation));
            final BsonDocument selected =
                    FindAndModifyCommandHandler.firstMatched(matches, request.sort(), collation);
            if (selected == null) {
                return FindAndModifyOutcome.removed(null);
            }
            final Document oneFilter = oneDocumentFilter(toDocument(selected));
            final DeleteManyResult result = memory.deleteMany(oneFilter);
            final int deleted = result.deletedCount() > 0 ? 1 : 0;
            return FindAndModifyOutcome.removed(deleted == 1 ? selected : null);
        });
    }

    private UpdateManyResult applyStoredUpdate(
            final InMemoryCollectionStore memory,
            final FindAndModifyRequest request,
            final Document filter,
            final Document query,
            final boolean upsert) {
        final CollectionStore.WriteOptions options = new CollectionStore.WriteOptions(
                arrayFilters(request), request.collation(), query, bypassDocumentValidation);
        if (request.updatePipeline() != null) {
            final List<Document> pipeline = new ArrayList<>(request.updatePipeline().size());
            for (final BsonValue stageValue : request.updatePipeline()) {
                pipeline.add(toDocument(stageValue.asDocument()));
            }
            return memory.updatePipeline(filter, List.copyOf(pipeline), false, upsert, options);
        }
        final Document update = toDocument(Objects.requireNonNull(request.update(), "update"));
        return memory.update(filter, update, false, upsert, options);
    }

    private static void validateUpdate(final FindAndModifyRequest request) {
        if (request.update() != null) {
            InMemoryCollectionStore.validateUpdate(toDocument(request.update()), arrayFilters(request));
        }
    }

    private static List<Document> arrayFilters(final FindAndModifyRequest request) {
        final List<Document> arrayFilters = new ArrayList<>(request.arrayFilters().size());
        for (final BsonDocument arrayFilter : request.arrayFilters()) {
            arrayFilters.add(toDocument(Objects.requireNonNull(arrayFilter, "arrayFilters entries must not be null")));
        }
        return arrayFilters;
    }

    private static List<BsonDocument> toBsonDocuments(final List<Document> documents) {
        final List<BsonDocument> converted = new ArrayList<>(documents.size());
        for (final Document document : documents) {
            converted.add(toBsonDocument(document));
        }
        return converted;
    }

    private static BsonDocument firstBson(final List<Document> documents) {
        if (documents.isEmpty()) {
            return null;
        }
        return toBsonDocument(documents.get(0));
    }

    private static Document toDocumentOrEmpty(final BsonDocument source) {
        return source == null || source.isEmpty() ? new Document() : toDocument(source);
    }

    static Document toDocument(final BsonDocument source) {
        if (source.isEmpty()) {
            return new Document();
        }
        return DOCUMENT_CODEC.decode(new BsonDocumentReader(source), DECODER_CONTEXT);
    }

    static BsonDocument toBsonDocument(final Document source) {
        if (source.isEmpty()) {
            return new BsonDocument();
        }
        return source.toBsonDocument(BsonDocument.class, DOCUMENT_CODEC_REGISTRY);
    }

    private static int toBoundedInt(final long value) {
        if (value < 0) {
            return 0;
        }
        return value > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) value;
    }

    private static BsonValue toBsonValue(final Object value) {
        if (value == null) {
            return BsonNull.VALUE;
        }
        if (value instanceof BsonValue bsonValue) {
            return bsonValue;
        }
        if (value instanceof Integer intValue) {
            return new BsonInt32(intValue);
        }
        if (value instanceof Long longValue) {
            return new BsonInt64(longValue);
        }
        if (value instanceof Double doubleValue) {
            return new BsonDouble(doubleValue);
        }
        if (value instanceof String stringValue) {
            return new BsonString(stringValue);
        }
        if (value instanceof Boolean booleanValue) {
            return BsonBoolean.valueOf(booleanValue);
        }
        if (value instanceof ObjectId objectIdValue) {
            return new BsonObjectId(objectIdValue);
        }
        if (value instanceof Decimal128 decimal128Value) {
            return new BsonDecimal128(decimal128Value);
        }
        if (value instanceof Date dateValue) {
            return new BsonDateTime(dateValue.getTime());
        }
        return toBsonDocument(new Document("value", value)).get("value");
    }

    private static Document firstMatch(
            final CollectionStore store, final Document filter, final CollationSupport.Config collation) {
        final List<Document> matches = store.find(filter, collation);
        if (matches.isEmpty()) {
            return null;
        }
        return matches.get(0);
    }

    private static Document oneDocumentFilter(final Document document) {
        if (document.containsKey("_id")) {
            return new Document("_id", document.get("_id"));
        }
        return toDocument(toBsonDocument(document));
    }

    private static TerminalWriteStagePlan resolveTerminalWriteStagePlan(final List<Document> pipeline) {
        MergeStage.Target target = null;
        MergeStage merge = null;
        List<Document> pipelineWithoutTerminalWrite = pipeline;
        for (int index = 0; index < pipeline.size(); index++) {
            final Document stage = pipeline.get(index);
            final boolean hasOut = stage.containsKey("$out");
            final boolean hasMerge = stage.containsKey("$merge");
            if (!hasOut && !hasMerge) {
                continue;
            }
            if (stage.size() != 1) {
                throw new IllegalArgumentException("each pipeline stage must contain exactly one field");
            }
            if (index != pipeline.size() - 1) {
                throw new UnsupportedFeatureException(
                        hasOut ? "aggregation.stage.$out.position" : "aggregation.stage.$merge.position",
                        hasOut
                                ? "$out stage must be the final pipeline stage"
                                : "$merge stage must be the final pipeline stage");
            }
            if (hasOut) {
                target = MergeStage.Target.parse(stage.get("$out"), "$out");
            } else {
                merge = MergeStage.parse(stage.get("$merge"));
                target = merge.target();
            }
            pipelineWithoutTerminalWrite = List.copyOf(pipeline.subList(0, index));
        }
        return new TerminalWriteStagePlan(pipelineWithoutTerminalWrite, target, merge);
    }

    private static boolean containsTerminalWriteStage(final List<BsonDocument> pipeline) {
        Objects.requireNonNull(pipeline, "pipeline");
        for (final BsonDocument stage : pipeline) {
            if (stage != null && (stage.containsKey("$out") || stage.containsKey("$merge"))) {
                return true;
            }
        }
        return false;
    }

    static final class CopyOnWriteTransactionCommandStore implements CommandStore {
        private final InMemoryEngineStore baselineSnapshot;
        private final EngineBackedCommandStore readDelegate;
        private volatile EngineBackedCommandStore writeDelegate;

        private CopyOnWriteTransactionCommandStore(final InMemoryEngineStore baselineSnapshot) {
            this.baselineSnapshot = Objects.requireNonNull(baselineSnapshot, "baselineSnapshot");
            this.readDelegate = new EngineBackedCommandStore(baselineSnapshot, baselineSnapshot, false);
        }

        InMemoryEngineStore baselineSnapshot() {
            return baselineSnapshot;
        }

        InMemoryEngineStore transactionSnapshot() {
            final EngineBackedCommandStore writable = writeDelegate;
            if (writable == null) {
                return baselineSnapshot;
            }
            if (!(writable.engineStore instanceof InMemoryEngineStore inMemoryWritableStore)) {
                throw new IllegalStateException("transaction write snapshot must be InMemoryEngineStore");
            }
            return inMemoryWritableStore;
        }

        boolean materializedWriteSnapshot() {
            return writeDelegate != null;
        }

        private EngineBackedCommandStore activeReadDelegate() {
            final EngineBackedCommandStore writable = writeDelegate;
            return writable == null ? readDelegate : writable;
        }

        private synchronized EngineBackedCommandStore materializeWriteDelegate() {
            if (writeDelegate == null) {
                final InMemoryEngineStore writableSnapshot = baselineSnapshot.snapshot();
                writeDelegate = new EngineBackedCommandStore(writableSnapshot, baselineSnapshot, false);
            }
            return writeDelegate;
        }

        @Override
        public int insert(final String database, final String collection, final List<BsonDocument> documents) {
            return materializeWriteDelegate().insert(database, collection, documents);
        }

        @Override
        public List<CollectionMetadata> listCollections(final String database) {
            return activeReadDelegate().listCollections(database);
        }

        @Override
        public List<String> listDatabaseNames() {
            return activeReadDelegate().listDatabaseNames();
        }

        @Override
        public CommandStore withoutDocumentValidation() {
            return materializeWriteDelegate().withoutDocumentValidation();
        }

        @Override
        public boolean createCollection(
                final String database, final String collection, final CollectionOptions validation) {
            return materializeWriteDelegate().createCollection(database, collection, validation);
        }

        @Override
        public CollectionOptions collectionOptions(final String database, final String collection) {
            return activeReadDelegate().collectionOptions(database, collection);
        }

        @Override
        public void modifyOptions(
                final String database, final String collection, final CollectionOptions changes) {
            materializeWriteDelegate().modifyOptions(database, collection, changes);
        }

        @Override
        public void dropIndexes(final String database, final String collection, final List<String> names) {
            materializeWriteDelegate().dropIndexes(database, collection, names);
        }

        @Override
        public Long modifyIndexTtl(
                final String database, final String collection, final String indexName, final Long expireAfterSeconds) {
            return materializeWriteDelegate().modifyIndexTtl(database, collection, indexName, expireAfterSeconds);
        }

        @Override
        public void renameCollection(
                final String fromDatabase,
                final String fromCollection,
                final String toDatabase,
                final String toCollection,
                final boolean dropTarget) {
            materializeWriteDelegate()
                    .renameCollection(fromDatabase, fromCollection, toDatabase, toCollection, dropTarget);
        }

        @Override
        public DropCollectionResult dropCollection(final String database, final String collection) {
            return materializeWriteDelegate().dropCollection(database, collection);
        }

        @Override
        public int dropDatabase(final String database) {
            return materializeWriteDelegate().dropDatabase(database);
        }

        @Override
        public List<BsonDocument> find(final String database, final String collection, final BsonDocument filter) {
            return activeReadDelegate().find(database, collection, filter);
        }

        @Override
        public List<BsonDocument> find(
                final String database,
                final String collection,
                final BsonDocument filter,
                final CollationSupport.Config collation) {
            return activeReadDelegate().find(database, collection, filter, collation);
        }

        @Override
        public List<BsonDocument> aggregate(
                final String database, final String collection, final List<BsonDocument> pipeline) {
            return aggregate(database, collection, pipeline, CollationSupport.Config.simple());
        }

        @Override
        public List<BsonDocument> aggregate(
                final String database,
                final String collection,
                final List<BsonDocument> pipeline,
                final CollationSupport.Config collation) {
            if (containsTerminalWriteStage(pipeline)) {
                return materializeWriteDelegate().aggregate(database, collection, pipeline, collation);
            }
            return activeReadDelegate().aggregate(database, collection, pipeline, collation);
        }

        @Override
        public void reset() {
            materializeWriteDelegate().reset();
        }

        @Override
        public CommandStore snapshotForTransaction() {
            return activeReadDelegate().snapshotForTransaction();
        }

        @Override
        public void publishTransactionSnapshot(final CommandStore snapshot) {
            activeReadDelegate().publishTransactionSnapshot(snapshot);
        }

        @Override
        public CreateIndexesResult createIndexes(
                final String database, final String collection, final List<IndexRequest> indexes) {
            return materializeWriteDelegate().createIndexes(database, collection, indexes);
        }

        @Override
        public List<IndexMetadata> listIndexes(final String database, final String collection) {
            return activeReadDelegate().listIndexes(database, collection);
        }

        @Override
        public UpdateResult update(final String database, final String collection, final List<UpdateRequest> updates) {
            return materializeWriteDelegate().update(database, collection, updates);
        }

        @Override
        public int delete(final String database, final String collection, final List<DeleteRequest> deletes) {
            return materializeWriteDelegate().delete(database, collection, deletes);
        }

        @Override
        public FindAndModifyOutcome findAndModify(
                final String database, final String collection, final FindAndModifyRequest request) {
            return materializeWriteDelegate().findAndModify(database, collection, request);
        }
    }

    /** {@code target} is set for {@code $out} and {@code $merge}, {@code merge} for {@code $merge} only. */
    private record TerminalWriteStagePlan(
            List<Document> pipelineWithoutTerminalWrite, MergeStage.Target target, MergeStage merge) {}
}
