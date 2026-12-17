package org.jongodb.engine;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.bson.BsonRegularExpression;
import org.bson.Document;
import org.bson.types.ObjectId;

/**
 * Basic synchronized in-memory collection store.
 */
public final class InMemoryCollectionStore implements CollectionStore {
    private static final long UNKNOWN = -1;

    // A stored document is never modified, only replaced: snapshots and transactions share the documents.
    private final List<Document> documents = new ArrayList<>();
    private final UniqueIndexes uniqueIndexes;
    private String fullName;
    private final Map<String, IndexMetadata> indexesByName = new LinkedHashMap<>();
    private final Clock clock;
    private CollectionOptions options = CollectionOptions.NONE;
    // Kept for capped collections only; UNKNOWN after any change other than an insert.
    private long storedBytes = UNKNOWN;
    // Only the live store of an engine records changes; snapshots (transaction copies) stay silent.
    private Namespace changeNamespace;
    private ChangeEventLog changeLog;

    InMemoryCollectionStore() {
        this(Clock.systemUTC());
    }

    InMemoryCollectionStore(final Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.uniqueIndexes = new UniqueIndexes();
        final Document idIndexKey = new Document("_id", 1);
        indexesByName.put(
                "_id_",
                new IndexMetadata("_id_", idIndexKey, true, false, null, null, null, null, List.of("_id")));
    }

    InMemoryCollectionStore(final Clock clock, final CollectionOptions options) {
        this(clock);
        this.options = options.normalized();
        final Document collation = (Document) options.storage().get("collation");
        if (collation != null) {
            indexesByName.put(
                    "_id_",
                    new IndexMetadata(
                            "_id_", new Document("_id", 1), true, false, null, collation, null, null, List.of("_id")));
        }
    }

    private InMemoryCollectionStore(final InMemoryCollectionStore source) {
        this.clock = source.clock;
        this.fullName = source.fullName;
        this.options = source.options;
        this.uniqueIndexes = source.uniqueIndexes.share();
        this.documents.addAll(source.documents);
        for (final Map.Entry<String, IndexMetadata> entry : source.indexesByName.entrySet()) {
            final IndexMetadata index = entry.getValue();
            this.indexesByName.put(
                    entry.getKey(),
                    new IndexMetadata(
                            index.name(),
                            DocumentCopies.copy(index.key()),
                            index.unique(),
                            index.sparse(),
                            index.partialFilterExpression() == null
                                    ? null
                                    : DocumentCopies.copy(index.partialFilterExpression()),
                            index.collation() == null ? null : DocumentCopies.copy(index.collation()),
                            index.expireAfterSeconds(),
                            index.options(),
                            List.copyOf(index.uniqueFieldPaths())));
        }
    }

    /** Names the collection in duplicate key errors. */
    synchronized void setNamespace(final Namespace namespace) {
        this.fullName = namespace.toString();
    }

    synchronized void attachChangeLog(final Namespace namespace, final ChangeEventLog log) {
        this.changeNamespace = Objects.requireNonNull(namespace, "namespace");
        this.changeLog = Objects.requireNonNull(log, "log");
    }

    synchronized InMemoryCollectionStore snapshot() {
        pruneExpiredDocuments();
        return new InMemoryCollectionStore(this);
    }

    synchronized CollectionState snapshotState() {
        pruneExpiredDocuments();
        return new CollectionState(documents, listIndexes(), options);
    }

    synchronized void replaceState(final CollectionState state) {
        Objects.requireNonNull(state, "state");

        final Map<String, IndexMetadata> copiedIndexes = toIndexMetadataMap(state.indexes());
        UniqueIndexes.requireUnique(fullName, state.documents(), copiedIndexes.values());

        if (changeLog != null) {
            changeLog.recordStateChange(changeNamespace, documents, state.documents());
        }
        documents.clear();
        documents.addAll(state.documents());
        indexesByName.clear();
        indexesByName.putAll(copiedIndexes);
        uniqueIndexes.invalidate();
        storedBytes = UNKNOWN;
        options = state.options();
    }

    /**
     * Checks what a transaction changed between {@code baseline} and {@code transaction} against this collection and
     * reserves its unique keys. The returned action then applies it and cannot fail. The caller holds this collection's
     * lock until then, and calls {@link #cancelCommit} instead if another collection of the transaction conflicts.
     */
    synchronized Runnable prepareCommit(
            final InMemoryCollectionStore baseline, final InMemoryCollectionStore transaction) {
        pruneExpiredDocuments();
        final List<TransactionChanges.Change> changes =
                TransactionChanges.between(baseline.documents, transaction.documents);
        // The transaction saw documents expire, which also happens here.
        final List<TtlRule> ttlRules = baseline.ttlRules();
        final long nowMillis = clock.millis();
        changes.removeIf(change -> change.after() == null
                && ttlRules.stream().anyMatch(rule -> rule.isExpired(change.before(), nowMillis)));

        int position = 0;
        for (final TransactionChanges.Change change : changes) {
            if (change.before() != null) {
                position = positionOf(change.before(), position);
                if (position < 0) {
                    throw commitConflict(change.before());
                }
            }
        }
        requireStillValid(changes, transaction.options);

        final List<CollectionStore.IndexDefinition> baselineIndexes = baseline.listIndexes();
        final List<CollectionStore.IndexDefinition> transactionIndexes = transaction.listIndexes();
        if (!transactionIndexes.equals(baselineIndexes)) {
            final Map<String, IndexMetadata> merged =
                    toIndexMetadataMap(mergeIndexes(baselineIndexes, transactionIndexes, listIndexes()));
            final List<Document> changed = new ArrayList<>(documents);
            applyTo(changed, changes);
            UniqueIndexes.requireUnique(fullName, changed, merged.values());
            return () -> {
                indexesByName.clear();
                indexesByName.putAll(merged);
                uniqueIndexes.invalidate();
                applyCommit(changes);
            };
        }

        uniqueIndexes.build(documents, indexesByName.values());
        for (final TransactionChanges.Change change : changes) {
            if (change.before() != null) {
                uniqueIndexes.removed(change.before(), indexesByName.values());
            }
        }
        for (final TransactionChanges.Change change : changes) {
            if (change.after() != null) {
                try {
                    uniqueIndexes.requireInsertable(
                            fullName, change.after(), null, documents, indexesByName.values());
                } catch (final DuplicateKeyException taken) {
                    // Another write took the key after the snapshot. The retry sees it and reports the duplicate.
                    throw commitConflict(change.after());
                }
                uniqueIndexes.added(change.after(), indexesByName.values());
            }
        }
        return () -> applyCommit(changes);
    }

    /** Whether a transaction that started with {@code baseline} changed nothing here. */
    synchronized boolean isUnchangedFrom(final InMemoryCollectionStore baseline) {
        return this == baseline
                || (TransactionChanges.between(baseline.documents, documents).isEmpty()
                        && listIndexes().equals(baseline.listIndexes())
                        && options.equals(baseline.options));
    }

    synchronized void cancelCommit() {
        uniqueIndexes.invalidate();
    }

    synchronized boolean isEmpty() {
        return documents.isEmpty();
    }

    private static WriteConflictException commitConflict(final Document document) {
        return new WriteConflictException("commit transaction write conflict on _id=" + document.get("_id"));
    }

    private void applyCommit(final List<TransactionChanges.Change> changes) {
        applyTo(documents, changes);
        for (final TransactionChanges.Change change : changes) {
            if (change.before() == null) {
                recordInsert(change.after());
            } else if (change.after() != null) {
                recordUpdate(change.before(), change.after(), false);
            }
        }
        for (final TransactionChanges.Change change : changes) {
            if (change.after() == null) {
                recordDelete(change.before());
            }
        }
        storedBytes = UNKNOWN;
        evictBeyondCap();
    }

    private static void applyTo(final List<Document> documents, final List<TransactionChanges.Change> changes) {
        final Map<Document, Document> replacements = new IdentityHashMap<>();
        for (final TransactionChanges.Change change : changes) {
            if (change.before() != null) {
                replacements.put(change.before(), change.after());
            }
        }
        if (!replacements.isEmpty()) {
            documents.replaceAll(document ->
                    replacements.containsKey(document) ? replacements.get(document) : document);
            documents.removeIf(Objects::isNull);
        }
        for (final TransactionChanges.Change change : changes) {
            if (change.before() == null) {
                documents.add(change.after());
            }
        }
    }

    /**
     * The transaction checked its writes against the options of its snapshot. When those changed meanwhile the server
     * makes the transaction retry; here that is only needed if a written document no longer passes.
     */
    private void requireStillValid(
            final List<TransactionChanges.Change> changes, final CollectionOptions checkedOptions) {
        if (!options.enforced() || options.equals(checkedOptions)) {
            return;
        }
        for (final TransactionChanges.Change change : changes) {
            if (change.after() != null && !CollectionValidator.accepts(options.validator(), change.after())) {
                throw new WriteConflictException("commit transaction write conflict: the collection validator changed and"
                        + " rejects _id=" + change.after().get("_id"));
            }
        }
    }

    /** Where a stored document is, or -1. The search starts at {@code from}, as callers go through the collection. */
    private int positionOf(final Document stored, final int from) {
        for (int offset = 0; offset < documents.size(); offset++) {
            final int position = (from + offset) % documents.size();
            if (documents.get(position) == stored) {
                return position;
            }
        }
        return -1;
    }

    public synchronized <T> T inLock(final Supplier<T> action) {
        return Objects.requireNonNull(action, "action").get();
    }

    @Override
    public void insertMany(List<Document> documents) {
        insertMany(documents, false);
    }

    @Override
    public synchronized void insertMany(final List<Document> documents, final boolean bypassDocumentValidation) {
        Objects.requireNonNull(documents, "documents");
        pruneExpiredDocuments();

        final List<Document> copiedDocuments = copyForInsert(documents);
        if (!bypassDocumentValidation) {
            requireValid(copiedDocuments);
        }
        addAll(copiedDocuments);
    }

    /** Adds all documents, or none if one of them violates an index. */
    private void addAll(final List<Document> additions) {
        int accepted = 0;
        try {
            for (final Document document : additions) {
                uniqueIndexes.requireInsertable(fullName, document, null, documents, indexesByName.values());
                uniqueIndexes.added(document, indexesByName.values());
                accepted++;
            }
        } finally {
            if (accepted < additions.size()) {
                for (final Document document : additions.subList(0, accepted)) {
                    uniqueIndexes.removed(document, indexesByName.values());
                }
            }
        }
        documents.addAll(additions);
        additions.forEach(this::recordInsert);
        if (options.capped()) {
            if (storedBytes != UNKNOWN) {
                additions.forEach(document -> storedBytes += EngineStateFiles.bsonSize(document));
            }
            evictBeyondCap();
        }
    }

    /** Drops the oldest documents of a capped collection; the newest stays even if it alone is too large. */
    private void evictBeyondCap() {
        if (!options.capped()) {
            return;
        }
        if (storedBytes == UNKNOWN) {
            storedBytes = documents.stream().mapToLong(EngineStateFiles::bsonSize).sum();
        }
        final long maxBytes = options.cappedLimit("size");
        final long maxCount = options.cappedLimit("max");
        int evicted = 0;
        while (documents.size() - evicted > 1 && (storedBytes > maxBytes || documents.size() - evicted > maxCount)) {
            final Document oldest = documents.get(evicted++);
            uniqueIndexes.removed(oldest, indexesByName.values());
            storedBytes -= EngineStateFiles.bsonSize(oldest);
        }
        documents.subList(0, evicted).clear();
    }

    @Override
    public synchronized void replaceAll(final List<Document> documents, final boolean bypassDocumentValidation) {
        final List<Document> copiedDocuments = copyForInsert(documents);
        if (!bypassDocumentValidation) {
            requireValid(copiedDocuments);
        }
        UniqueIndexes.requireUnique(fullName, copiedDocuments, indexesByName.values());

        this.documents.forEach(this::recordDelete);
        this.documents.clear();
        this.documents.addAll(copiedDocuments);
        uniqueIndexes.invalidate();
        storedBytes = UNKNOWN;
        copiedDocuments.forEach(this::recordInsert);
    }

    @Override
    public synchronized CollectionOptions options() {
        return options;
    }

    @Override
    public synchronized void modifyOptions(final CollectionOptions changes) {
        options = options.modifiedBy(changes);
        storedBytes = UNKNOWN;
        evictBeyondCap();
    }

    private void requireValid(final List<Document> inserted) {
        for (final Document document : inserted) {
            if (rejectsWrite(null, document)) {
                throw CollectionValidator.failure(options.validator(), document);
            }
        }
    }

    /** {@code before} is null for an insert. A write that changes nothing is never rejected. */
    private boolean rejectsWrite(final Document before, final Document after) {
        if (!options.enforced() || after.equals(before)) {
            return false;
        }
        if (CollectionValidator.accepts(options.validator(), after)) {
            return false;
        }
        return before == null
                || !options.moderate()
                || CollectionValidator.accepts(options.validator(), before);
    }

    private static List<Document> copyForInsert(final List<Document> documents) {
        List<Document> copiedDocuments = new ArrayList<>(documents.size());
        for (Document document : documents) {
            if (document == null) {
                throw new IllegalArgumentException("documents must not contain null");
            }
            final Document copiedDocument = DocumentCopies.copy(document);
            putIdFirst(copiedDocument);
            copiedDocuments.add(copiedDocument);
        }
        return copiedDocuments;
    }

    @Override
    public synchronized CreateIndexesResult createIndexes(List<IndexDefinition> indexes) {
        Objects.requireNonNull(indexes, "indexes");
        pruneExpiredDocuments();

        final int numIndexesBefore = indexesByName.size();
        final Map<String, IndexMetadata> candidateIndexes = new LinkedHashMap<>(indexesByName);
        for (IndexDefinition index : indexes) {
            if (index == null) {
                throw new IllegalArgumentException("indexes must not contain null");
            }

            final String name = requireNonBlankIndexName(index.name());
            final Document key = requireNonEmptyIndexKey(index.key());
            final IndexMetadata existing = candidateIndexes.get(name);
            if (existing != null) {
                if (sameIndexSpec(existing, key, index) || idIndexRecreation(name, key, index)) {
                    continue;
                }
                if (sameIndexIdentity(existing, key, index)) {
                    throw new IndexConflictException(
                            85,
                            "IndexOptionsConflict",
                            "An equivalent index already exists with the same name but different options.");
                }
                throw new IndexConflictException(
                        86,
                        "IndexKeySpecsConflict",
                        "An existing index has the same name as the requested index.");
            }

            for (final IndexMetadata other : candidateIndexes.values()) {
                if (!sameIndexIdentity(other, key, index)) {
                    continue;
                }
                if (Objects.equals(other.expireAfterSeconds(), index.expireAfterSeconds())) {
                    throw new IndexConflictException(
                            85,
                            "IndexOptionsConflict",
                            "Index already exists with a different name: " + other.name());
                }
                throw new IndexConflictException(
                        85,
                        "IndexOptionsConflict",
                        "An equivalent index already exists with a different name and options.");
            }

            final List<String> uniqueFieldPaths = index.unique() ? indexFieldPaths(key) : List.of();
            final Document partialFilterExpression =
                    index.partialFilterExpression() == null ? null : DocumentCopies.copy(index.partialFilterExpression());
            final Document collation = index.collation() == null ? null : DocumentCopies.copy(index.collation());
            candidateIndexes.put(
                    name,
                    new IndexMetadata(
                            name,
                            key,
                            index.unique(),
                            index.sparse(),
                            partialFilterExpression,
                            collation,
                            index.expireAfterSeconds(),
                            index.options(),
                            uniqueFieldPaths));
        }

        if (options.capped()
                && candidateIndexes.values().stream().anyMatch(index -> index.expireAfterSeconds() != null)) {
            throw ServerErrorException.of(
                    67, "CannotCreateIndex", "Cannot create a TTL index on a capped collection");
        }
        UniqueIndexes.requireUnique(fullName, documents, candidateIndexes.values());

        indexesByName.clear();
        indexesByName.putAll(candidateIndexes);
        uniqueIndexes.invalidate();
        storedBytes = UNKNOWN;
        return new CreateIndexesResult(numIndexesBefore, indexesByName.size());
    }

    @Override
    public synchronized List<IndexDefinition> listIndexes() {
        pruneExpiredDocuments();
        final List<IndexDefinition> listed = new ArrayList<>(indexesByName.size());
        for (final IndexMetadata metadata : indexesByName.values()) {
            listed.add(new IndexDefinition(
                    metadata.name(),
                    metadata.key(),
                    metadata.unique(),
                    metadata.sparse(),
                    metadata.partialFilterExpression(),
                    metadata.collation(),
                    metadata.expireAfterSeconds(),
                    metadata.options()));
        }
        return List.copyOf(listed);
    }

    @Override
    public synchronized void dropIndexes(final List<String> names) {
        for (final String name : names) {
            if (!"_id_".equals(name)) {
                indexesByName.remove(name);
            }
        }
        uniqueIndexes.invalidate();
        storedBytes = UNKNOWN;
    }

    @Override
    public synchronized Long modifyIndexTtl(final String name, final Long expireAfterSeconds) {
        final IndexMetadata index = indexesByName.get(name);
        if (index == null) {
            throw new IllegalArgumentException("cannot find index " + name);
        }
        indexesByName.put(
                name,
                new IndexMetadata(
                        index.name(),
                        index.key(),
                        index.unique(),
                        index.sparse(),
                        index.partialFilterExpression(),
                        index.collation(),
                        expireAfterSeconds,
                        index.options(),
                        index.uniqueFieldPaths()));
        return index.expireAfterSeconds();
    }

    @Override
    public synchronized List<Document> findAll() {
        pruneExpiredDocuments();
        return copyDocuments(documents);
    }

    @Override
    public synchronized Iterable<Document> scanAll() {
        pruneExpiredDocuments();
        return List.copyOf(documents);
    }

    @Override
    public synchronized List<Document> find(Document filter) {
        return find(filter, CollationSupport.Config.simple());
    }

    @Override
    public List<Document> find(final Document filter, final CollationSupport.Config collation) {
        return copyDocuments(scan(filter, collation));
    }

    @Override
    public synchronized Iterable<Document> scanCandidates(
            final Document filter, final CollationSupport.Config collation) {
        pruneExpiredDocuments();
        return List.copyOf(uniqueIndexes.candidates(filter, collation, documents, indexesByName.values()));
    }

    @Override
    public synchronized List<Document> scan(final Document filter, final CollationSupport.Config collation) {
        pruneExpiredDocuments();
        final Document effectiveFilter = filter == null ? new Document() : filter;
        QueryMatcher.validate(effectiveFilter);
        final CollationSupport.Config effectiveCollation =
                collation == null ? CollationSupport.Config.simple() : collation;
        return matching(effectiveFilter, effectiveCollation, false);
    }

    @Override
    public synchronized List<Document> aggregate(final List<Document> pipeline) {
        Objects.requireNonNull(pipeline, "pipeline");
        pruneExpiredDocuments();

        final List<Document> copiedPipeline = new ArrayList<>(pipeline.size());
        for (final Document stage : pipeline) {
            if (stage == null) {
                throw new IllegalArgumentException("pipeline stages must not contain null");
            }
            copiedPipeline.add(DocumentCopies.copy(stage));
        }

        return AggregationPipeline.execute(documents, copiedPipeline);
    }

    @Override
    public synchronized UpdateManyResult update(
            final Document filter, final Document update, final boolean multi, final boolean upsert) {
        return update(filter, update, multi, upsert, List.of());
    }

    @Override
    public UpdateManyResult update(
            final Document filter,
            final Document update,
            final boolean multi,
            final boolean upsert,
            final List<Document> arrayFilters) {
        return update(
                filter,
                update,
                multi,
                upsert,
                new WriteOptions(arrayFilters, CollationSupport.Config.simple(), null, false));
    }

    /** Fails like {@link #update} would on an update document that cannot be parsed. */
    public static void validateUpdate(final Document update, final List<Document> arrayFilters) {
        UpdateApplier.parse(update, arrayFilters);
    }

    /** Rejects a query that an upsert may not have, whether or not it matches a document. */
    public static void validateUpsertQuery(final Document query) {
        UpsertSeed.rejectExpr(query);
    }

    @Override
    public synchronized UpdateManyResult update(
            final Document filter,
            final Document update,
            final boolean multi,
            final boolean upsert,
            final WriteOptions options) {
        pruneExpiredDocuments();
        final Document effectiveFilter = filter == null ? new Document() : DocumentCopies.copy(filter);
        QueryMatcher.validate(effectiveFilter);
        final Document effectiveUpdate = update == null ? null : DocumentCopies.copy(update);
        final List<Document> effectiveArrayFilters = copyArrayFilters(options.arrayFilters());
        final UpdateApplier.ParsedUpdate parsedUpdate =
                UpdateApplier.parse(effectiveUpdate, effectiveArrayFilters, options.collation());
        if (upsert) {
            UpsertSeed.rejectExpr(effectiveFilter);
        }

        final List<Document> matchedDocuments = matching(effectiveFilter, options.filterCollation(), !multi);

        if (matchedDocuments.isEmpty()) {
            if (!upsert) {
                return new UpdateManyResult(0, 0);
            }
            return applyUpsert(effectiveFilter, parsedUpdate, options.bypassDocumentValidation());
        }

        int modifiedCount = 0;
        int position = 0;
        for (final Document document : matchedDocuments) {
            final Document updated = DocumentCopies.copy(document);
            final String matchedIndex = parsedUpdate.positional()
                    ? PositionalMatch.find(
                            document,
                            options.selectedBy() == null ? effectiveFilter : options.selectedBy(),
                            options.collation())
                    : null;
            if (UpdateApplier.apply(updated, parsedUpdate, matchedIndex)) {
                position = replaceStored(
                        position,
                        document,
                        updated,
                        parsedUpdate.replacementStyle(),
                        options.bypassDocumentValidation());
                modifiedCount++;
            }
        }
        return new UpdateManyResult(matchedDocuments.size(), modifiedCount);
    }

    /**
     * Changes one stored document. Like the server, an update of several documents changes them one after the other: a
     * failure leaves those before it updated, and a key freed by a later document is not free yet. The search for the
     * document starts at {@code from}; its position is returned.
     */
    private int replaceStored(
            final int from,
            final Document stored,
            final Document updated,
            final boolean replacement,
            final boolean bypassDocumentValidation) {
        if (!bypassDocumentValidation && rejectsWrite(stored, updated)) {
            throw CollectionValidator.failure(options.validator(), updated);
        }
        uniqueIndexes.requireInsertable(fullName, updated, stored, documents, indexesByName.values());
        final int position = positionOf(stored, from);
        uniqueIndexes.removed(stored, indexesByName.values());
        storedBytes = UNKNOWN;
        documents.set(position, updated);
        uniqueIndexes.added(updated, indexesByName.values());
        recordUpdate(stored, updated, replacement);
        return position;
    }

    @Override
    public UpdateManyResult updatePipeline(
            final Document filter,
            final List<Document> pipeline,
            final boolean multi,
            final boolean upsert) {
        return updatePipeline(filter, pipeline, multi, upsert, WriteOptions.DEFAULTS);
    }

    @Override
    public synchronized UpdateManyResult updatePipeline(
            final Document filter,
            final List<Document> pipeline,
            final boolean multi,
            final boolean upsert,
            final WriteOptions options) {
        final boolean openedNow = AggregationExpressions.openCommandNow();
        try {
            return updatePipelineInScope(filter, pipeline, multi, upsert, options);
        } finally {
            AggregationExpressions.closeCommandNow(openedNow);
        }
    }

    private UpdateManyResult updatePipelineInScope(
            final Document filter,
            final List<Document> pipeline,
            final boolean multi,
            final boolean upsert,
            final WriteOptions options) {
        pruneExpiredDocuments();
        final Document effectiveFilter = filter == null ? new Document() : DocumentCopies.copy(filter);
        QueryMatcher.validate(effectiveFilter);
        if (upsert) {
            UpsertSeed.rejectExpr(effectiveFilter);
        }
        final List<Document> effectivePipeline = new ArrayList<>();
        for (final Document stage : Objects.requireNonNull(pipeline, "pipeline")) {
            effectivePipeline.add(DocumentCopies.copy(Objects.requireNonNull(stage, "pipeline stage")));
        }
        final List<Document> matchedDocuments = matching(effectiveFilter, options.filterCollation(), !multi);

        if (matchedDocuments.isEmpty()) {
            if (!upsert) {
                return new UpdateManyResult(0, 0);
            }
            return applyPipelineUpsert(effectiveFilter, effectivePipeline, options.bypassDocumentValidation());
        }

        int modifiedCount = 0;
        int position = 0;
        for (final Document document : matchedDocuments) {
            final Document result = runUpdatePipeline(document, effectivePipeline);
            final Document updated = withIdOf(document, result);
            // The server counts a pipeline that drops _id as a modification although _id is put back.
            if (!UpdateApplier.identical(document, result)) {
                modifiedCount++;
            }
            if (!UpdateApplier.identical(document, updated)) {
                position = replaceStored(position, document, updated, false, options.bypassDocumentValidation());
            }
        }
        return new UpdateManyResult(matchedDocuments.size(), modifiedCount);
    }

    private static Document runUpdatePipeline(
            final Document source, final List<Document> pipeline) {
        final List<Document> results = AggregationPipeline.execute(List.of(DocumentCopies.copy(source)), pipeline);
        if (results.size() != 1) {
            throw new IllegalArgumentException("update pipeline must produce exactly one document per input document");
        }
        return results.get(0);
    }

    // A pipeline may drop or move _id, but the stored document keeps it, as the first field.
    private static Document withIdOf(final Document source, final Document updated) {
        if (!source.containsKey("_id")) {
            return withIdFirst(updated);
        }
        if (updated.containsKey("_id") && !UpdateApplier.identical(source.get("_id"), updated.get("_id"))) {
            throw UpdateException.immutableField("After applying the update, the (immutable) field '_id' was found to have"
                    + " been altered to _id: " + UpdateTree.describe(updated.get("_id")));
        }
        final Document restored = new Document("_id", source.get("_id"));
        restored.putAll(updated);
        return DocumentCopies.copy(restored);
    }

    private static Document withIdFirst(final Document document) {
        if (!document.containsKey("_id")) {
            return DocumentCopies.copy(document);
        }
        final Document ordered = new Document("_id", document.get("_id"));
        ordered.putAll(document);
        return DocumentCopies.copy(ordered);
    }

    @Override
    public synchronized void merge(
            final List<Document> results, final MergeStage stage, final boolean bypassDocumentValidation) {
        pruneExpiredDocuments();
        if (!stage.isCoveredBy(listIndexes())) {
            throw ServerErrorException.location(51183, "Cannot find index to verify that join fields will be unique");
        }
        final Map<AggregationKey, Document> storedByKey = new HashMap<>();
        for (final Document document : documents) {
            storedByKey.putIfAbsent(stage.storedKey(document), document);
        }
        // The server sends the writes in unordered batches: a failure is reported after the others are applied.
        RuntimeException failure = null;
        for (final Document result : results) {
            try {
                mergeOne(result, stage, storedByKey, bypassDocumentValidation);
            } catch (final IllegalArgumentException | DuplicateKeyException | DocumentValidationException exception) {
                failure = failure == null ? exception : failure;
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void mergeOne(
            final Document result,
            final MergeStage stage,
            final Map<AggregationKey, Document> storedByKey,
            final boolean bypassDocumentValidation) {
        final Document source = withIdFirst(result);
        if (source.get("_id") == null && stage.on().contains("_id")) {
            source.put("_id", new ObjectId());
        }
        final AggregationKey key = stage.sourceKey(source);
        final Document stored = storedByKey.get(key);
        if (stored == null) {
            switch (stage.whenNotMatched()) {
                case DISCARD -> {}
                case FAIL -> throw ServerErrorException.of(
                        13113,
                        "MergeStageNoMatchingDocument",
                        "$merge could not find a matching document in the target collection for at least one document in"
                                + " the source collection");
                default -> {
                    final Document inserted = withIdFirst(stage.insertedResult(source));
                    inserted.putIfAbsent("_id", new ObjectId());
                    if (!bypassDocumentValidation) {
                        requireValid(List.of(inserted));
                    }
                    addAll(List.of(inserted));
                    storedByKey.put(key, inserted);
                }
            }
            return;
        }
        if (stage.whenMatched() == MergeStage.WhenMatched.FAIL) {
            throw UniqueIndexes.duplicate(fullName, stage.on(), stored);
        }
        final Document updated = withIdOf(stored, stage.matchedResult(stored, source));
        if (UpdateApplier.identical(stored, updated)) {
            return;
        }
        replaceStored(
                0, stored, updated, stage.whenMatched() == MergeStage.WhenMatched.REPLACE, bypassDocumentValidation);
        storedByKey.remove(key);
        storedByKey.put(stage.storedKey(updated), updated);
    }

    private UpdateManyResult applyPipelineUpsert(
            final Document filter, final List<Document> pipeline, final boolean bypassDocumentValidation) {
        final Document seed = UpsertSeed.forUpdate(filter);
        final Document upsertedDocument = withIdOf(seed, runUpdatePipeline(seed, pipeline));
        putIdFirst(upsertedDocument);

        if (!bypassDocumentValidation) {
            requireValid(List.of(upsertedDocument));
        }
        addAll(List.of(upsertedDocument));
        return new UpdateManyResult(0, 0, DocumentCopies.copyAny(upsertedDocument.get("_id")));
    }

    private static List<Document> copyArrayFilters(final List<Document> arrayFilters) {
        if (arrayFilters == null || arrayFilters.isEmpty()) {
            return List.of();
        }
        final List<Document> copied = new ArrayList<>(arrayFilters.size());
        for (final Document filter : arrayFilters) {
            copied.add(DocumentCopies.copy(Objects.requireNonNull(filter, "arrayFilters entries must not be null")));
        }
        return List.copyOf(copied);
    }

    @Override
    public DeleteManyResult deleteMany(final Document filter) {
        return deleteMany(filter, CollationSupport.Config.simple());
    }

    @Override
    public synchronized DeleteManyResult deleteMany(final Document filter, final CollationSupport.Config collation) {
        pruneExpiredDocuments();
        Document effectiveFilter = filter == null ? new Document() : DocumentCopies.copy(filter);
        QueryMatcher.validate(effectiveFilter);

        final List<Document> deleted = matching(effectiveFilter, collation, false);
        removeStored(deleted);
        return new DeleteManyResult(deleted.size(), deleted.size());
    }

    /** The stored documents themselves, not copies. */
    private List<Document> matching(
            final Document filter, final CollationSupport.Config collation, final boolean firstOnly) {
        final List<Document> matches = new ArrayList<>();
        for (final Document document : uniqueIndexes.candidates(filter, collation, documents, indexesByName.values())) {
            if (QueryMatcher.matches(document, filter, collation)) {
                matches.add(document);
                if (firstOnly) {
                    break;
                }
            }
        }
        return matches;
    }

    private void removeStored(final List<Document> removed) {
        if (removed.isEmpty()) {
            return;
        }
        final Set<Document> remaining = Collections.newSetFromMap(new IdentityHashMap<>());
        remaining.addAll(removed);
        documents.removeIf(remaining::contains);
        storedBytes = UNKNOWN;
        for (final Document document : removed) {
            uniqueIndexes.removed(document, indexesByName.values());
            recordDelete(document);
        }
    }

    private void pruneExpiredDocuments() {
        final List<TtlRule> ttlRules = ttlRules();
        if (ttlRules.isEmpty() || documents.isEmpty()) {
            return;
        }

        final long nowMillis = clock.millis();
        final List<Document> expired = new ArrayList<>();
        for (final Document document : documents) {
            for (final TtlRule ttlRule : ttlRules) {
                if (ttlRule.isExpired(document, nowMillis)) {
                    expired.add(document);
                    break;
                }
            }
        }
        removeStored(expired);
    }

    private void recordInsert(final Document document) {
        if (changeLog != null) {
            changeLog.recordInsert(changeNamespace, document);
        }
    }

    private void recordUpdate(final Document before, final Document after, final boolean replacement) {
        if (changeLog != null) {
            changeLog.recordUpdate(changeNamespace, before, after, replacement);
        }
    }

    private void recordDelete(final Document document) {
        if (changeLog != null) {
            changeLog.recordDelete(changeNamespace, document);
        }
    }

    private List<TtlRule> ttlRules() {
        final List<TtlRule> rules = new ArrayList<>();
        for (final IndexMetadata index : indexesByName.values()) {
            if (index.expireAfterSeconds() == null
                    || index.key().size() != 1
                    || index.partialFilterExpression() != null) {
                continue;
            }
            final String fieldPath = index.key().keySet().iterator().next();
            if (fieldPath == null || fieldPath.isBlank()) {
                continue;
            }
            rules.add(new TtlRule(fieldPath, index.expireAfterSeconds() * 1000L));
        }
        return rules;
    }

    private static Long dateLikeMillis(final Object value) {
        if (value instanceof Date dateValue) {
            return dateValue.getTime();
        }
        if (value instanceof Instant instantValue) {
            return instantValue.toEpochMilli();
        }
        return null;
    }

    private UpdateManyResult applyUpsert(
            final Document filter,
            final UpdateApplier.ParsedUpdate parsedUpdate,
            final boolean bypassDocumentValidation) {
        final Document upsertedDocument =
                parsedUpdate.replacementStyle() ? UpsertSeed.forReplacement(filter) : UpsertSeed.forUpdate(filter);
        UpdateApplier.applyForUpsertInsert(upsertedDocument, parsedUpdate);
        putIdFirst(upsertedDocument);

        if (!bypassDocumentValidation) {
            requireValid(List.of(upsertedDocument));
        }
        addAll(List.of(upsertedDocument));
        return new UpdateManyResult(0, 0, DocumentCopies.copyAny(upsertedDocument.get("_id")));
    }

    /** Creates a missing {@code _id}; the server stores it as the first field. */
    private static void putIdFirst(final Document document) {
        final Object id = document.containsKey("_id") ? document.get("_id") : new ObjectId();
        if (id instanceof List<?> || id instanceof BsonRegularExpression || id instanceof Pattern) {
            throw UpdateException.invalidIdField(
                    "The '_id' value cannot be of type " + AggregationExpressions.typeName(id));
        }
        if (!document.isEmpty() && "_id".equals(document.keySet().iterator().next())) {
            return;
        }
        final Map<String, Object> fields = new LinkedHashMap<>(document);
        document.clear();
        document.put("_id", id);
        fields.remove("_id");
        document.putAll(fields);
    }

    private static String requireNonBlankIndexName(final String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("index name must not be blank");
        }
        return name;
    }

    private static Document requireNonEmptyIndexKey(final Document key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("index key must not be empty");
        }
        return DocumentCopies.copy(key);
    }

    private static boolean idIndexRecreation(final String name, final Document key, final IndexDefinition index) {
        return "_id_".equals(name)
                && sameIndexKey(key, new Document("_id", 1))
                && !index.sparse()
                && index.partialFilterExpression() == null
                && index.collation() == null
                && index.expireAfterSeconds() == null;
    }

    private static boolean sameIndexSpec(
            final IndexMetadata existing, final Document key, final IndexDefinition requested) {
        return sameIndexIdentity(existing, key, requested)
                && Objects.equals(existing.expireAfterSeconds(), requested.expireAfterSeconds());
    }

    private static boolean sameIndexIdentity(
            final IndexMetadata existing, final Document key, final IndexDefinition requested) {
        return sameIndexKey(existing.key(), key)
                && existing.unique() == requested.unique()
                && existing.sparse() == requested.sparse()
                && sameOptionalDocument(existing.partialFilterExpression(), requested.partialFilterExpression())
                && sameOptionalDocument(existing.collation(), requested.collation());
    }

    private static boolean sameIndexKey(final Document left, final Document right) {
        if (left.size() != right.size()) {
            return false;
        }
        final Iterator<Map.Entry<String, Object>> leftEntries = left.entrySet().iterator();
        final Iterator<Map.Entry<String, Object>> rightEntries = right.entrySet().iterator();
        while (leftEntries.hasNext()) {
            final Map.Entry<String, Object> leftEntry = leftEntries.next();
            final Map.Entry<String, Object> rightEntry = rightEntries.next();
            if (!leftEntry.getKey().equals(rightEntry.getKey())) {
                return false;
            }
            if (!sameKeyDirection(leftEntry.getValue(), rightEntry.getValue())) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameKeyDirection(final Object left, final Object right) {
        if (left instanceof Number && right instanceof Number) {
            return MongoValueComparator.equals(left, right);
        }
        return Objects.deepEquals(left, right);
    }

    private static boolean sameOptionalDocument(final Document left, final Document right) {
        if (left == null || right == null) {
            return left == right;
        }
        return left.toJson().equals(right.toJson());
    }

    private static List<String> indexFieldPaths(final Document key) {
        final List<String> fieldPaths = new ArrayList<>(key.size());
        for (final String fieldPath : key.keySet()) {
            if (fieldPath == null || fieldPath.isBlank()) {
                continue;
            }
            fieldPaths.add(fieldPath);
        }
        return List.copyOf(fieldPaths);
    }

    private static Object resolvePathValue(final Document document, final String path) {
        if (path == null || path.isEmpty()) {
            return null;
        }
        if (!path.contains(".")) {
            return document.get(path);
        }

        String[] segments = path.split("\\.");
        Object current = document;
        for (String segment : segments) {
            if (!(current instanceof Map<?, ?> mapValue)) {
                return null;
            }
            current = mapValue.get(segment);
            if (current == null) {
                return null;
            }
        }
        return current;
    }

    private static List<Document> copyDocuments(final List<Document> source) {
        final List<Document> copied = new ArrayList<>(source.size());
        for (final Document document : source) {
            copied.add(DocumentCopies.copy(Objects.requireNonNull(document, "document")));
        }
        return List.copyOf(copied);
    }

    private static List<CollectionStore.IndexDefinition> mergeIndexes(
            final List<CollectionStore.IndexDefinition> baselineIndexes,
            final List<CollectionStore.IndexDefinition> transactionIndexes,
            final List<CollectionStore.IndexDefinition> currentIndexes) {
        final Map<String, CollectionStore.IndexDefinition> baselineByName = indexByName(baselineIndexes);
        final Map<String, CollectionStore.IndexDefinition> transactionByName = indexByName(transactionIndexes);
        final LinkedHashMap<String, CollectionStore.IndexDefinition> mergedByName = new LinkedHashMap<>(indexByName(currentIndexes));

        for (final Map.Entry<String, CollectionStore.IndexDefinition> baselineEntry : baselineByName.entrySet()) {
            final String name = baselineEntry.getKey();
            if (transactionByName.containsKey(name)) {
                continue;
            }
            mergedByName.remove(name);
        }

        for (final CollectionStore.IndexDefinition transactionIndex : transactionIndexes) {
            mergedByName.put(transactionIndex.name(), transactionIndex);
        }

        return List.copyOf(mergedByName.values());
    }

    private static Map<String, CollectionStore.IndexDefinition> indexByName(
            final List<CollectionStore.IndexDefinition> indexes) {
        final LinkedHashMap<String, CollectionStore.IndexDefinition> byName = new LinkedHashMap<>();
        for (final CollectionStore.IndexDefinition index : indexes) {
            byName.put(requireNonBlankIndexName(index.name()), index);
        }
        return byName;
    }

    private static Map<String, IndexMetadata> toIndexMetadataMap(final List<CollectionStore.IndexDefinition> definitions) {
        final LinkedHashMap<String, IndexMetadata> byName = new LinkedHashMap<>();
        for (final CollectionStore.IndexDefinition definition : definitions) {
            final String name = requireNonBlankIndexName(definition.name());
            if (byName.containsKey(name)) {
                throw new IllegalArgumentException("duplicate index name: " + name);
            }

            final Document key = requireNonEmptyIndexKey(definition.key());
            final List<String> uniqueFieldPaths = definition.unique() ? indexFieldPaths(key) : List.of();
            final Document partialFilterExpression = definition.partialFilterExpression() == null
                    ? null
                    : DocumentCopies.copy(definition.partialFilterExpression());
            final Document collation =
                    definition.collation() == null ? null : DocumentCopies.copy(definition.collation());
            byName.put(
                    name,
                    new IndexMetadata(
                            name,
                            key,
                            definition.unique(),
                            definition.sparse(),
                            partialFilterExpression,
                            collation,
                            definition.expireAfterSeconds(),
                            definition.options(),
                            uniqueFieldPaths));
        }
        return byName;
    }

    private record TtlRule(String fieldPath, long expireAfterMillis) {
        private boolean isExpired(final Document document, final long nowMillis) {
            final Long fieldMillis = dateLikeMillis(resolvePathValue(document, fieldPath));
            return fieldMillis != null && fieldMillis + expireAfterMillis <= nowMillis;
        }
    }

    record CollectionState(
            List<Document> documents,
            List<CollectionStore.IndexDefinition> indexes,
            CollectionStore.CollectionOptions options) {
        CollectionState {
            documents = documents == null ? List.of() : List.copyOf(documents);
            indexes = indexes == null ? List.of() : List.copyOf(indexes);
        }
    }

    public static final class IndexConflictException extends RuntimeException {
        private final int code;
        private final String codeName;

        public IndexConflictException(final int code, final String codeName, final String message) {
            super(message);
            this.code = code;
            this.codeName = codeName;
        }

        public int code() {
            return code;
        }

        public String codeName() {
            return codeName;
        }
    }
}
