package org.jongodb.engine;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.Supplier;
import org.bson.Document;
import org.bson.types.ObjectId;

/**
 * Basic synchronized in-memory collection store.
 */
public final class InMemoryCollectionStore implements CollectionStore {
    private final List<Document> documents = new ArrayList<>();
    private final Map<String, IndexMetadata> indexesByName = new LinkedHashMap<>();
    private final Clock clock;
    private ValidationOptions validation = ValidationOptions.NONE;
    // Only the live store of an engine records changes; snapshots (transaction copies) stay silent.
    private Namespace changeNamespace;
    private ChangeEventLog changeLog;

    InMemoryCollectionStore() {
        this(Clock.systemUTC());
    }

    InMemoryCollectionStore(final Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
        final Document idIndexKey = new Document("_id", 1);
        indexesByName.put(
                "_id_",
                new IndexMetadata("_id_", idIndexKey, true, false, null, null, null, List.of("_id")));
    }

    InMemoryCollectionStore(final Clock clock, final ValidationOptions validation) {
        this(clock);
        this.validation = validation.normalized();
    }

    private InMemoryCollectionStore(final InMemoryCollectionStore source) {
        this.clock = source.clock;
        this.validation = source.validation;
        for (final Document sourceDocument : source.documents) {
            this.documents.add(DocumentCopies.copy(sourceDocument));
        }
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
                            List.copyOf(index.uniqueFieldPaths())));
        }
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
        return new CollectionState(copyDocuments(documents), listIndexes(), validation);
    }

    synchronized void replaceState(final CollectionState state) {
        Objects.requireNonNull(state, "state");

        final List<Document> copiedDocuments = copyDocuments(state.documents());
        final Map<String, IndexMetadata> copiedIndexes = toIndexMetadataMap(state.indexes());
        validateUniqueConstraints(copiedDocuments, copiedIndexes.values());

        if (changeLog != null) {
            changeLog.recordStateChange(changeNamespace, documents, copiedDocuments);
        }
        documents.clear();
        documents.addAll(copiedDocuments);
        indexesByName.clear();
        indexesByName.putAll(copiedIndexes);
        validation = state.validation();
    }

    static boolean statesEqual(final CollectionState left, final CollectionState right) {
        if (left == null || right == null) {
            return left == right;
        }
        return left.documents().equals(right.documents())
                && left.indexes().equals(right.indexes())
                && left.validation().equals(right.validation());
    }

    static CollectionState mergeTransactionState(
            final CollectionState baselineState,
            final CollectionState transactionState,
            final CollectionState currentState) {
        final CollectionState baseline = baselineState == null ? emptyState() : baselineState;
        final CollectionState transaction = transactionState == null ? emptyState() : transactionState;
        final CollectionState current = currentState == null ? emptyState() : currentState;

        final List<Document> mergedDocuments = mergeTransactionDocuments(
                baseline.documents(), transaction.documents(), current.documents());

        final List<CollectionStore.IndexDefinition> mergedIndexes = mergeIndexes(
                baseline.indexes(),
                transaction.indexes(),
                current.indexes());

        // Validation options cannot change inside a transaction, so the live ones win; a collection that only the
        // transaction knows keeps its own.
        final ValidationOptions mergedValidation =
                currentState == null ? transaction.validation() : current.validation();
        if (!mergedValidation.equals(transaction.validation())) {
            requireStillValid(baseline.documents(), transaction.documents(), mergedValidation);
        }

        return new CollectionState(mergedDocuments, mergedIndexes, mergedValidation);
    }

    /**
     * The transaction checked its writes against the options of its snapshot. When those changed meanwhile the server
     * makes the transaction retry; here that is only needed if a written document no longer passes.
     */
    private static void requireStillValid(
            final List<Document> baseline, final List<Document> transaction, final ValidationOptions validation) {
        if (!validation.enforced()) {
            return;
        }
        for (final Document written : diffDocuments(transaction, baseline)) {
            if (!CollectionValidator.accepts(validation.validator(), written)) {
                throw new WriteConflictException("commit transaction write conflict: the collection validator changed and"
                        + " rejects _id=" + written.get("_id"));
            }
        }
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
        validateUniqueAdditions(this.documents, copiedDocuments, indexesByName.values());

        this.documents.addAll(copiedDocuments);
        for (final Document inserted : copiedDocuments) {
            recordInsert(inserted);
        }
    }

    @Override
    public synchronized void replaceAll(final List<Document> documents, final boolean bypassDocumentValidation) {
        final List<Document> copiedDocuments = copyForInsert(documents);
        if (!bypassDocumentValidation) {
            requireValid(copiedDocuments);
        }
        validateUniqueConstraints(copiedDocuments, indexesByName.values());

        this.documents.forEach(this::recordDelete);
        this.documents.clear();
        this.documents.addAll(copiedDocuments);
        copiedDocuments.forEach(this::recordInsert);
    }

    @Override
    public synchronized void mergeById(final List<Document> documents, final boolean bypassDocumentValidation) {
        pruneExpiredDocuments();
        final List<Document> merged = new ArrayList<>(this.documents);
        final Map<Object, Integer> positionById = new HashMap<>();
        for (int position = 0; position < merged.size(); position++) {
            positionById.putIfAbsent(merged.get(position).get("_id"), position);
        }

        // The server writes $merge output as an unordered batch: a rejected document does not stop the others.
        DocumentValidationException rejected = null;
        for (final Document incoming : copyForInsert(documents)) {
            final Integer position = positionById.get(incoming.get("_id"));
            final Document existing = position == null ? null : merged.get(position);
            final Document candidate = existing == null ? incoming : DocumentCopies.copy(existing);
            if (existing != null) {
                candidate.putAll(incoming);
            }
            if (!bypassDocumentValidation && rejectsWrite(existing, candidate)) {
                if (rejected == null) {
                    rejected = CollectionValidator.failure(validation.validator(), candidate);
                }
                continue;
            }
            if (existing == null) {
                positionById.put(candidate.get("_id"), merged.size());
                merged.add(candidate);
            } else {
                merged.set(position, candidate);
            }
        }
        validateUniqueConstraints(merged, indexesByName.values());

        for (int position = 0; position < merged.size(); position++) {
            final Document before = position < this.documents.size() ? this.documents.get(position) : null;
            final Document after = merged.get(position);
            if (before == null) {
                recordInsert(after);
            } else if (!before.equals(after)) {
                recordUpdate(before, after, false);
            }
        }
        this.documents.clear();
        this.documents.addAll(merged);
        if (rejected != null) {
            throw rejected;
        }
    }

    @Override
    public synchronized ValidationOptions validationOptions() {
        return validation;
    }

    @Override
    public synchronized void modifyValidation(final ValidationOptions changes) {
        validation = validation.modifiedBy(changes);
    }

    private void requireValid(final List<Document> inserted) {
        for (final Document document : inserted) {
            if (rejectsWrite(null, document)) {
                throw CollectionValidator.failure(validation.validator(), document);
            }
        }
    }

    /** {@code before} is null for an insert. A write that changes nothing is never rejected. */
    private boolean rejectsWrite(final Document before, final Document after) {
        if (!validation.enforced() || after.equals(before)) {
            return false;
        }
        if (CollectionValidator.accepts(validation.validator(), after)) {
            return false;
        }
        return before == null
                || !validation.moderate()
                || CollectionValidator.accepts(validation.validator(), before);
    }

    private static List<Document> copyForInsert(final List<Document> documents) {
        List<Document> copiedDocuments = new ArrayList<>(documents.size());
        for (Document document : documents) {
            if (document == null) {
                throw new IllegalArgumentException("documents must not contain null");
            }
            final Document copiedDocument = DocumentCopies.copy(document);
            if (!copiedDocument.containsKey("_id")) {
                copiedDocument.put("_id", new ObjectId());
            }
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
                            uniqueFieldPaths));
        }

        validateUniqueConstraints(documents, candidateIndexes.values());

        indexesByName.clear();
        indexesByName.putAll(candidateIndexes);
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
                    metadata.expireAfterSeconds()));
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
                        index.uniqueFieldPaths()));
        return index.expireAfterSeconds();
    }

    @Override
    public synchronized List<Document> findAll() {
        pruneExpiredDocuments();
        return copyMatchingDocuments(new Document(), CollationSupport.Config.simple());
    }

    @Override
    public synchronized Iterable<Document> scanAll() {
        pruneExpiredDocuments();
        final List<Document> snapshot = List.copyOf(documents);
        return () -> new Iterator<>() {
            private int index = 0;

            @Override
            public boolean hasNext() {
                return index < snapshot.size();
            }

            @Override
            public Document next() {
                if (!hasNext()) {
                    throw new NoSuchElementException("no more documents");
                }
                return DocumentCopies.copy(snapshot.get(index++));
            }
        };
    }

    @Override
    public synchronized List<Document> find(Document filter) {
        return find(filter, CollationSupport.Config.simple());
    }

    @Override
    public synchronized List<Document> find(final Document filter, final CollationSupport.Config collation) {
        pruneExpiredDocuments();
        final Document effectiveFilter = filter == null ? new Document() : filter;
        QueryMatcher.validate(effectiveFilter);
        final CollationSupport.Config effectiveCollation =
                collation == null ? CollationSupport.Config.simple() : collation;
        return copyMatchingDocuments(effectiveFilter, effectiveCollation);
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

        final List<Document> source = new ArrayList<>(documents.size());
        for (final Document document : documents) {
            source.add(DocumentCopies.copy(document));
        }
        return AggregationPipeline.execute(source, copiedPipeline);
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
        return update(filter, update, multi, upsert, arrayFilters, false);
    }

    @Override
    public synchronized UpdateManyResult update(
            final Document filter,
            final Document update,
            final boolean multi,
            final boolean upsert,
            final List<Document> arrayFilters,
            final boolean bypassDocumentValidation) {
        pruneExpiredDocuments();
        final Document effectiveFilter = filter == null ? new Document() : DocumentCopies.copy(filter);
        QueryMatcher.validate(effectiveFilter);
        final Document effectiveUpdate = update == null ? null : DocumentCopies.copy(update);
        final List<Document> effectiveArrayFilters = copyArrayFilters(arrayFilters);
        final UpdateApplier.ParsedUpdate parsedUpdate = UpdateApplier.parse(effectiveUpdate, effectiveArrayFilters);

        final List<Document> matchedDocuments = new ArrayList<>();
        for (final Document document : documents) {
            if (QueryMatcher.matches(document, effectiveFilter)) {
                matchedDocuments.add(document);
                if (!multi) {
                    break;
                }
            }
        }

        if (matchedDocuments.isEmpty()) {
            if (!upsert) {
                return new UpdateManyResult(0, 0);
            }
            return applyUpsert(effectiveFilter, parsedUpdate, bypassDocumentValidation);
        }

        for (final Document document : matchedDocuments) {
            UpdateApplier.validateApplicable(document, parsedUpdate);
        }

        final IdentityHashMap<Document, UpdatePreview> previewsByDocument = new IdentityHashMap<>(matchedDocuments.size());
        for (final Document document : matchedDocuments) {
            final Document previewDocument = DocumentCopies.copy(document);
            final boolean modified = UpdateApplier.apply(previewDocument, parsedUpdate);
            previewsByDocument.put(document, new UpdatePreview(previewDocument, modified));
        }
        return applyPreviews(
                matchedDocuments, previewsByDocument, parsedUpdate.replacementStyle(), bypassDocumentValidation);
    }

    private UpdateManyResult applyPreviews(
            final List<Document> matchedDocuments,
            final IdentityHashMap<Document, UpdatePreview> previewsByDocument,
            final boolean replacement,
            final boolean bypassDocumentValidation) {
        // The server updates one document at a time: those before a rejected one stay updated.
        DocumentValidationException rejected = null;
        final List<Document> modifiedDocuments = new ArrayList<>(matchedDocuments.size());
        for (final Document document : matchedDocuments) {
            final UpdatePreview preview = previewsByDocument.get(document);
            if (rejected == null
                    && preview.modified()
                    && !bypassDocumentValidation
                    && rejectsWrite(document, preview.updatedDocument())) {
                rejected = CollectionValidator.failure(validation.validator(), preview.updatedDocument());
            }
            if (rejected != null) {
                previewsByDocument.remove(document);
            } else if (preview.modified()) {
                modifiedDocuments.add(document);
            }
        }

        if (!modifiedDocuments.isEmpty()) {
            validateUniqueAfterUpdate(documents, previewsByDocument, indexesByName.values());
        }

        for (final Document document : modifiedDocuments) {
            final Document before = changeLog == null ? null : DocumentCopies.copy(document);
            document.clear();
            document.putAll(previewsByDocument.get(document).updatedDocument());
            recordUpdate(before, document, replacement);
        }
        if (rejected != null) {
            throw rejected;
        }
        return new UpdateManyResult(matchedDocuments.size(), modifiedDocuments.size());
    }

    @Override
    public UpdateManyResult updatePipeline(
            final Document filter,
            final List<Document> pipeline,
            final boolean multi,
            final boolean upsert) {
        return updatePipeline(filter, pipeline, multi, upsert, false);
    }

    @Override
    public synchronized UpdateManyResult updatePipeline(
            final Document filter,
            final List<Document> pipeline,
            final boolean multi,
            final boolean upsert,
            final boolean bypassDocumentValidation) {
        final boolean openedNow = AggregationExpressions.openCommandNow();
        try {
            return updatePipelineInScope(filter, pipeline, multi, upsert, bypassDocumentValidation);
        } finally {
            AggregationExpressions.closeCommandNow(openedNow);
        }
    }

    private UpdateManyResult updatePipelineInScope(
            final Document filter,
            final List<Document> pipeline,
            final boolean multi,
            final boolean upsert,
            final boolean bypassDocumentValidation) {
        pruneExpiredDocuments();
        final Document effectiveFilter = filter == null ? new Document() : DocumentCopies.copy(filter);
        QueryMatcher.validate(effectiveFilter);
        final List<Document> effectivePipeline = new ArrayList<>();
        for (final Document stage : Objects.requireNonNull(pipeline, "pipeline")) {
            effectivePipeline.add(DocumentCopies.copy(Objects.requireNonNull(stage, "pipeline stage")));
        }
        if (effectivePipeline.isEmpty()) {
            throw new IllegalArgumentException("update pipeline must not be empty");
        }

        final List<Document> matchedDocuments = new ArrayList<>();
        for (final Document document : documents) {
            if (QueryMatcher.matches(document, effectiveFilter)) {
                matchedDocuments.add(document);
                if (!multi) {
                    break;
                }
            }
        }

        if (matchedDocuments.isEmpty()) {
            if (!upsert) {
                return new UpdateManyResult(0, 0);
            }
            return applyPipelineUpsert(effectiveFilter, effectivePipeline, bypassDocumentValidation);
        }

        final IdentityHashMap<Document, UpdatePreview> previewsByDocument =
                new IdentityHashMap<>(matchedDocuments.size());
        for (final Document document : matchedDocuments) {
            final Document updated = applyPipelineToDocument(document, effectivePipeline);
            final boolean modified = !Objects.deepEquals(document, updated);
            previewsByDocument.put(document, new UpdatePreview(updated, modified));
        }
        return applyPreviews(matchedDocuments, previewsByDocument, false, bypassDocumentValidation);
    }

    private static Document applyPipelineToDocument(
            final Document source, final List<Document> pipeline) {
        final List<Document> results = AggregationPipeline.execute(List.of(DocumentCopies.copy(source)), pipeline);
        if (results.size() != 1) {
            throw new IllegalArgumentException("update pipeline must produce exactly one document per input document");
        }
        final Document updated = results.get(0);
        if (source.containsKey("_id")
                && (!updated.containsKey("_id")
                        || !Objects.deepEquals(source.get("_id"), updated.get("_id")))) {
            throw new IllegalArgumentException("update pipeline cannot change immutable field '_id'");
        }
        return DocumentCopies.copy(updated);
    }

    private UpdateManyResult applyPipelineUpsert(
            final Document filter, final List<Document> pipeline, final boolean bypassDocumentValidation) {
        final Document upsertedDocument = applyPipelineToDocument(upsertSeed(filter), pipeline);
        if (!upsertedDocument.containsKey("_id")) {
            upsertedDocument.put("_id", new ObjectId());
        }

        if (!bypassDocumentValidation) {
            requireValid(List.of(upsertedDocument));
        }
        validateUniqueAdditions(documents, List.of(upsertedDocument), indexesByName.values());
        documents.add(upsertedDocument);
        recordInsert(upsertedDocument);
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
    public synchronized DeleteManyResult deleteMany(Document filter) {
        pruneExpiredDocuments();
        Document effectiveFilter = filter == null ? new Document() : DocumentCopies.copy(filter);
        QueryMatcher.validate(effectiveFilter);

        long deletedCount = 0;
        Iterator<Document> iterator = documents.iterator();
        while (iterator.hasNext()) {
            Document document = iterator.next();
            if (QueryMatcher.matches(document, effectiveFilter)) {
                iterator.remove();
                deletedCount++;
                recordDelete(document);
            }
        }

        return new DeleteManyResult(deletedCount, deletedCount);
    }

    private List<Document> copyMatchingDocuments(final Document filter, final CollationSupport.Config collation) {
        List<Document> matches = new ArrayList<>();
        for (Document document : documents) {
            if (QueryMatcher.matches(document, filter, collation)) {
                matches.add(DocumentCopies.copy(document));
            }
        }
        return matches;
    }

    private void pruneExpiredDocuments() {
        final List<TtlRule> ttlRules = ttlRules();
        if (ttlRules.isEmpty() || documents.isEmpty()) {
            return;
        }

        final long nowMillis = clock.millis();
        final Iterator<Document> iterator = documents.iterator();
        while (iterator.hasNext()) {
            final Document document = iterator.next();
            for (final TtlRule ttlRule : ttlRules) {
                if (ttlRule.isExpired(document, nowMillis)) {
                    iterator.remove();
                    recordDelete(document);
                    break;
                }
            }
        }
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
        final Document seed = upsertSeed(filter);
        final Document upsertedDocument = DocumentCopies.copy(seed);

        UpdateApplier.validateApplicableForUpsertInsert(upsertedDocument, parsedUpdate);
        UpdateApplier.applyForUpsertInsert(upsertedDocument, parsedUpdate);

        if (!upsertedDocument.containsKey("_id")) {
            upsertedDocument.put("_id", new ObjectId());
        }

        if (!bypassDocumentValidation) {
            requireValid(List.of(upsertedDocument));
        }
        validateUniqueAdditions(documents, List.of(upsertedDocument), indexesByName.values());

        documents.add(upsertedDocument);
        recordInsert(upsertedDocument);
        return new UpdateManyResult(0, 0, DocumentCopies.copyAny(upsertedDocument.get("_id")));
    }

    private static Document upsertSeed(final Document filter) {
        final Document seed = new Document();
        if (filter == null || filter.isEmpty()) {
            return seed;
        }

        appendUpsertSeed(seed, filter);
        return seed;
    }

    private static void appendUpsertSeed(final Document seed, final Map<?, ?> filter) {
        if (filter == null || filter.isEmpty()) {
            return;
        }

        for (final Map.Entry<?, ?> entry : filter.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                continue;
            }
            if (key == null || key.isEmpty() || key.startsWith("$")) {
                if ("$and".equals(key)) {
                    appendUpsertSeedFromAndClauses(seed, entry.getValue());
                }
                continue;
            }
            if (isOperatorDocument(entry.getValue())) {
                if (seedFromOperatorFilter(seed, key, entry.getValue())) {
                    continue;
                }
                continue;
            }
            setPathValue(seed, key, entry.getValue());
        }
    }

    private static void appendUpsertSeedFromAndClauses(final Document seed, final Object clausesValue) {
        if (!(clausesValue instanceof List<?> clauses)) {
            return;
        }

        for (final Object clause : clauses) {
            if (clause instanceof Map<?, ?> clauseMap) {
                appendUpsertSeed(seed, clauseMap);
            }
        }
    }

    private static boolean isOperatorDocument(final Object value) {
        if (!(value instanceof Map<?, ?> mapValue) || mapValue.isEmpty()) {
            return false;
        }
        for (final Object key : mapValue.keySet()) {
            if (!(key instanceof String fieldName) || !fieldName.startsWith("$")) {
                return false;
            }
        }
        return true;
    }

    private static boolean seedFromOperatorFilter(final Document seed, final String key, final Object value) {
        if (!"_id".equals(key) || !(value instanceof Map<?, ?> operatorMap)) {
            return false;
        }
        final Object typeOperand = operatorMap.get("$type");
        if (isNullType(typeOperand)) {
            setPathValue(seed, key, null);
            return true;
        }

        if (operatorMap.containsKey("$eq") && operatorMap.get("$eq") == null) {
            setPathValue(seed, key, null);
            return true;
        }
        return false;
    }

    private static boolean isNullType(final Object value) {
        if (value instanceof String textValue) {
            return "null".equalsIgnoreCase(textValue);
        }
        if (value instanceof Number numberValue) {
            return numberValue.intValue() == 10;
        }
        if (value instanceof List<?> listValue) {
            for (final Object item : listValue) {
                if (isNullType(item)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void setPathValue(final Document target, final String path, final Object value) {
        final String[] segments = path.split("\\.");
        @SuppressWarnings("unchecked")
        Map<String, Object> current = (Map<String, Object>) target;

        for (int i = 0; i < segments.length - 1; i++) {
            final String segment = segments[i];
            if (segment.isEmpty()) {
                return;
            }

            final Object existing = current.get(segment);
            if (existing == null) {
                final Document created = new Document();
                current.put(segment, created);
                current = created;
                continue;
            }
            if (!(existing instanceof Map<?, ?> mapExisting)) {
                return;
            }
            current = castStringMap(mapExisting);
        }

        final String leaf = segments[segments.length - 1];
        if (leaf.isEmpty()) {
            return;
        }
        if (current.containsKey(leaf) && !Objects.deepEquals(current.get(leaf), value)) {
            return;
        }
        current.put(leaf, DocumentCopies.copyAny(value));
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

    /** Checks every unique index over the whole candidate collection; used where no prior state can be trusted. */
    private static void validateUniqueConstraints(
            final List<Document> candidateDocuments, final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            if (!enforcesUniqueness(index)) {
                continue;
            }
            final CollationSupport.Config collation = indexCollation(index);
            final UniqueKeyBuckets seen = new UniqueKeyBuckets();
            for (final Document document : candidateDocuments) {
                final List<UniqueValueKey> keys = uniqueKeysOf(document, index, collation, -1);
                final UniqueValueKey duplicate = seen.firstEqual(keys);
                if (duplicate != null) {
                    throw new DuplicateKeyException(duplicateKeyMessage(index, duplicate.values));
                }
                seen.addAll(keys);
            }
        }
    }

    /**
     * Stored documents already satisfy every unique index, so only the additions are checked: against the stored
     * documents and against each other. The violation reported is the one a full scan of stored-then-added documents
     * would hit first — the earliest addition with a key equal to one before it. Keys of one document never collide
     * with each other.
     */
    private static void validateUniqueAdditions(
            final List<Document> stored, final List<Document> additions, final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            if (!enforcesUniqueness(index)) {
                continue;
            }
            final CollationSupport.Config collation = indexCollation(index);
            final UniqueKeyBuckets added = new UniqueKeyBuckets();
            UniqueValueKey violation = null;
            int violationPosition = Integer.MAX_VALUE;
            for (int position = 0; position < additions.size(); position++) {
                final List<UniqueValueKey> keys = uniqueKeysOf(additions.get(position), index, collation, position);
                if (violation == null) {
                    violation = added.firstEqual(keys);
                    if (violation != null) {
                        violationPosition = position;
                    }
                }
                added.addAll(keys);
            }
            if (!added.isEmpty()) {
                for (final Document document : stored) {
                    for (final UniqueValueKey key : uniqueKeysOf(document, index, collation, -1)) {
                        for (final UniqueValueKey addition : added.sameHash(key)) {
                            if (addition.position < violationPosition && addition.equals(key)) {
                                violation = addition;
                                violationPosition = addition.position;
                            }
                        }
                    }
                }
            }
            if (violation != null) {
                throw new DuplicateKeyException(duplicateKeyMessage(index, violation.values));
            }
        }
    }

    /**
     * Unmodified documents already satisfy every unique index, so only the modified documents are checked. The
     * violation reported is the one a full scan of the updated collection would hit first — the earliest document,
     * in collection order, with a key equal to one before it — which may be an unmodified document after a modified
     * one.
     */
    private static void validateUniqueAfterUpdate(
            final List<Document> documents,
            final Map<Document, UpdatePreview> previewsByDocument,
            final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            if (!enforcesUniqueness(index)) {
                continue;
            }
            final CollationSupport.Config collation = indexCollation(index);
            final UniqueKeyBuckets modified = new UniqueKeyBuckets();
            UniqueValueKey violation = null;
            int violationPosition = Integer.MAX_VALUE;
            for (int position = 0; position < documents.size(); position++) {
                final UpdatePreview preview = previewsByDocument.get(documents.get(position));
                if (preview == null || !preview.modified()) {
                    continue;
                }
                final List<UniqueValueKey> keys = uniqueKeysOf(preview.updatedDocument(), index, collation, position);
                if (violation == null) {
                    violation = modified.firstEqual(keys);
                    if (violation != null) {
                        violationPosition = position;
                    }
                }
                modified.addAll(keys);
            }
            if (!modified.isEmpty()) {
                for (int position = 0; position < violationPosition && position < documents.size(); position++) {
                    final Document document = documents.get(position);
                    final UpdatePreview preview = previewsByDocument.get(document);
                    if (preview != null && preview.modified()) {
                        continue;
                    }
                    for (final UniqueValueKey key : uniqueKeysOf(document, index, collation, position)) {
                        for (final UniqueValueKey changed : modified.sameHash(key)) {
                            final int later = Math.max(position, changed.position);
                            if (later < violationPosition && changed.equals(key)) {
                                violation = later == position ? key : changed;
                                violationPosition = later;
                            }
                        }
                    }
                }
            }
            if (violation != null) {
                throw new DuplicateKeyException(duplicateKeyMessage(index, violation.values));
            }
        }
    }

    private static boolean enforcesUniqueness(final IndexMetadata index) {
        return index.unique() && !index.uniqueFieldPaths().isEmpty();
    }

    private static CollationSupport.Config indexCollation(final IndexMetadata index) {
        return index.collation() == null
                ? CollationSupport.Config.simple()
                : CollationSupport.Config.fromDocument(index.collation());
    }

    /**
     * Returns the document's index keys: one per element of an array met along a key path (multikey), the cartesian
     * product across the paths of a compound index. Empty when the document is outside the index (partial filter),
     * and a sparse index drops every key whose fields are all missing.
     */
    private static List<UniqueValueKey> uniqueKeysOf(
            final Document document,
            final IndexMetadata index,
            final CollationSupport.Config collation,
            final int position) {
        if (index.partialFilterExpression() != null
                && !QueryMatcher.matches(document, index.partialFilterExpression(), collation)) {
            return List.of();
        }
        final List<String> paths = index.uniqueFieldPaths();
        final List<List<Object>> pathValues = new ArrayList<>(paths.size());
        for (final String path : paths) {
            pathValues.add(IndexKeyPaths.values(document, path));
        }
        final List<UniqueValueKey> keys = new ArrayList<>(1);
        appendKeyCombinations(pathValues, 0, new Object[paths.size()], index.sparse(), collation, position, keys);
        return keys;
    }

    private static void appendKeyCombinations(
            final List<List<Object>> pathValues,
            final int depth,
            final Object[] combination,
            final boolean sparse,
            final CollationSupport.Config collation,
            final int position,
            final List<UniqueValueKey> keys) {
        if (depth == pathValues.size()) {
            final Object[] values = new Object[combination.length];
            boolean allMissing = true;
            for (int i = 0; i < combination.length; i++) {
                if (combination[i] == IndexKeyPaths.MISSING) {
                    values[i] = null;
                } else {
                    values[i] = combination[i];
                    allMissing = false;
                }
            }
            if (!(sparse && allMissing)) {
                keys.add(new UniqueValueKey(values, collation, position));
            }
            return;
        }
        for (final Object value : pathValues.get(depth)) {
            combination[depth] = value;
            appendKeyCombinations(pathValues, depth + 1, combination, sparse, collation, position, keys);
        }
    }

    private static String duplicateKeyMessage(final IndexMetadata index, final Object[] duplicateValues) {
        final StringBuilder duplicateKeyBuilder = new StringBuilder();
        for (int i = 0; i < index.uniqueFieldPaths().size(); i++) {
            if (i > 0) {
                duplicateKeyBuilder.append(", ");
            }
            final Object value = duplicateValues[i];
            duplicateKeyBuilder
                    .append(index.uniqueFieldPaths().get(i))
                    .append(": ")
                    .append(value instanceof String ? "\"" + value + "\"" : String.valueOf(value));
        }
        return "E11000 duplicate key error index: "
                + index.name()
                + " dup key: { "
                + duplicateKeyBuilder
                + " }";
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

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castStringMap(final Map<?, ?> source) {
        return (Map<String, Object>) source;
    }

    private static CollectionState emptyState() {
        return new CollectionState(List.of(), List.of(), ValidationOptions.NONE);
    }

    private static List<Document> copyDocuments(final List<Document> source) {
        final List<Document> copied = new ArrayList<>(source.size());
        for (final Document document : source) {
            copied.add(DocumentCopies.copy(Objects.requireNonNull(document, "document")));
        }
        return List.copyOf(copied);
    }

    private static List<Document> mergeTransactionDocuments(
            final List<Document> baselineDocuments,
            final List<Document> transactionDocuments,
            final List<Document> currentDocuments) {
        final Map<String, Document> baselineById = documentsById(baselineDocuments);
        final Map<String, Document> transactionById = documentsById(transactionDocuments);
        final Map<String, Document> currentById = documentsById(currentDocuments);
        if (baselineById == null || transactionById == null || currentById == null) {
            return mergeTransactionDocumentsByCanonical(baselineDocuments, transactionDocuments, currentDocuments);
        }

        // A document the transaction inserted, updated, or deleted conflicts when that same
        // _id also differs from the transaction's baseline in the live collection.
        final LinkedHashMap<String, Object> changedIds = new LinkedHashMap<>();
        for (final Map.Entry<String, Document> entry : baselineById.entrySet()) {
            if (!sameCanonical(entry.getValue(), transactionById.get(entry.getKey()))) {
                changedIds.put(entry.getKey(), entry.getValue().get("_id"));
            }
        }
        for (final Map.Entry<String, Document> entry : transactionById.entrySet()) {
            if (!baselineById.containsKey(entry.getKey())) {
                changedIds.put(entry.getKey(), entry.getValue().get("_id"));
            }
        }
        for (final Map.Entry<String, Object> changed : changedIds.entrySet()) {
            if (!sameCanonical(baselineById.get(changed.getKey()), currentById.get(changed.getKey()))) {
                throw new WriteConflictException("commit transaction write conflict on _id=" + changed.getValue());
            }
        }

        final List<Document> merged = new ArrayList<>(copyDocuments(currentDocuments));
        for (final Map.Entry<String, Object> changed : changedIds.entrySet()) {
            removeFirstDocumentById(merged, changed.getValue());
            final Document transactionDocument = transactionById.get(changed.getKey());
            if (transactionDocument != null) {
                merged.add(DocumentCopies.copy(transactionDocument));
            }
        }
        return merged;
    }

    private static List<Document> mergeTransactionDocumentsByCanonical(
            final List<Document> baselineDocuments,
            final List<Document> transactionDocuments,
            final List<Document> currentDocuments) {
        final List<Document> mergedDocuments = new ArrayList<>(copyDocuments(currentDocuments));
        final List<Document> removedDocuments = diffDocuments(baselineDocuments, transactionDocuments);
        for (final Document removedDocument : removedDocuments) {
            final Object removedId = removedDocument.get("_id");
            if (removedId != null && removeFirstDocumentById(mergedDocuments, removedId)) {
                continue;
            }
            removeFirstDocumentByCanonical(mergedDocuments, removedDocument);
        }

        final List<Document> addedDocuments = diffDocuments(transactionDocuments, baselineDocuments);
        for (final Document addedDocument : addedDocuments) {
            final Object addedId = addedDocument.get("_id");
            if (addedId != null) {
                final boolean presentInBaseline = containsDocumentWithId(baselineDocuments, addedId);
                final boolean presentInCurrent = containsDocumentWithId(mergedDocuments, addedId);
                if (presentInCurrent && !presentInBaseline) {
                    throw new WriteConflictException("commit transaction write conflict on _id=" + addedId);
                }
                removeFirstDocumentById(mergedDocuments, addedId);
            }
            mergedDocuments.add(DocumentCopies.copy(addedDocument));
        }
        return mergedDocuments;
    }

    private static Map<String, Document> documentsById(final List<Document> documents) {
        final LinkedHashMap<String, Document> byId = new LinkedHashMap<>();
        for (final Document document : documents) {
            if (document == null || document.get("_id") == null) {
                return null;
            }
            final String key = new Document("id", document.get("_id")).toJson();
            if (byId.containsKey(key)) {
                return null;
            }
            byId.put(key, document);
        }
        return byId;
    }

    private static boolean sameCanonical(final Document left, final Document right) {
        if (left == null || right == null) {
            return left == right;
        }
        return canonicalDocumentKey(left).equals(canonicalDocumentKey(right));
    }

    private static List<Document> diffDocuments(final List<Document> source, final List<Document> subtract) {
        final Map<String, Integer> subtractCounts = new HashMap<>();
        for (final Document document : subtract) {
            subtractCounts.merge(canonicalDocumentKey(document), 1, Integer::sum);
        }

        final List<Document> difference = new ArrayList<>();
        for (final Document document : source) {
            final String key = canonicalDocumentKey(document);
            final Integer remaining = subtractCounts.get(key);
            if (remaining == null || remaining == 0) {
                difference.add(DocumentCopies.copy(document));
                continue;
            }
            if (remaining == 1) {
                subtractCounts.remove(key);
            } else {
                subtractCounts.put(key, remaining - 1);
            }
        }
        return difference;
    }

    private static boolean removeFirstDocumentById(final List<Document> documents, final Object targetId) {
        final Iterator<Document> iterator = documents.iterator();
        while (iterator.hasNext()) {
            final Document candidate = iterator.next();
            if (Objects.deepEquals(candidate.get("_id"), targetId)) {
                iterator.remove();
                return true;
            }
        }
        return false;
    }

    private static boolean containsDocumentWithId(final List<Document> documents, final Object targetId) {
        for (final Document candidate : documents) {
            if (Objects.deepEquals(candidate.get("_id"), targetId)) {
                return true;
            }
        }
        return false;
    }

    private static boolean removeFirstDocumentByCanonical(final List<Document> documents, final Document targetDocument) {
        final String targetKey = canonicalDocumentKey(targetDocument);
        final Iterator<Document> iterator = documents.iterator();
        while (iterator.hasNext()) {
            final Document candidate = iterator.next();
            if (targetKey.equals(canonicalDocumentKey(candidate))) {
                iterator.remove();
                return true;
            }
        }
        return false;
    }

    private static String canonicalDocumentKey(final Document document) {
        return document.toJson();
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
                            uniqueFieldPaths));
        }
        return byName;
    }

    private record UpdatePreview(Document updatedDocument, boolean modified) {}

    private record TtlRule(String fieldPath, long expireAfterMillis) {
        private boolean isExpired(final Document document, final long nowMillis) {
            final Long fieldMillis = dateLikeMillis(resolvePathValue(document, fieldPath));
            return fieldMillis != null && fieldMillis + expireAfterMillis <= nowMillis;
        }
    }

    record CollectionState(
            List<Document> documents,
            List<CollectionStore.IndexDefinition> indexes,
            CollectionStore.ValidationOptions validation) {
        CollectionState {
            documents = documents == null ? List.of() : copyDocuments(documents);
            indexes = indexes == null ? List.of() : List.copyOf(indexes);
        }
    }

    private record IndexMetadata(
            String name,
            Document key,
            boolean unique,
            boolean sparse,
            Document partialFilterExpression,
            Document collation,
            Long expireAfterSeconds,
            List<String> uniqueFieldPaths) {}

    private static final class UniqueValueKey {
        private final Object[] values;
        private final CollationSupport.Config collation;
        private final int position;
        private final int hash;

        private UniqueValueKey(final Object[] values, final CollationSupport.Config collation, final int position) {
            this.values = values == null ? new Object[0] : values;
            this.collation = Objects.requireNonNull(collation, "collation");
            this.position = position;
            int combined = 1;
            for (final Object value : this.values) {
                combined = 31 * combined + uniqueHash(value, collation);
            }
            this.hash = combined;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof UniqueValueKey that)) {
                return false;
            }
            if (hash != that.hash || values.length != that.values.length) {
                return false;
            }
            for (int i = 0; i < values.length; i++) {
                if (!uniqueValuesEqual(values[i], that.values[i], collation)) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    /**
     * Keys grouped by hash; a lookup compares against every key in the bucket with {@link UniqueValueKey#equals},
     * so the result matches a pairwise scan without relying on that equality being transitive.
     */
    private static final class UniqueKeyBuckets {
        private final Map<Integer, List<UniqueValueKey>> byHash = new HashMap<>();

        void add(final UniqueValueKey key) {
            byHash.computeIfAbsent(key.hash, ignored -> new ArrayList<>(1)).add(key);
        }

        List<UniqueValueKey> sameHash(final UniqueValueKey key) {
            return byHash.getOrDefault(key.hash, List.of());
        }

        void addAll(final List<UniqueValueKey> keys) {
            for (final UniqueValueKey key : keys) {
                add(key);
            }
        }

        /** Returns the first of {@code keys} equal to a key already added, or null. */
        UniqueValueKey firstEqual(final List<UniqueValueKey> keys) {
            for (final UniqueValueKey key : keys) {
                for (final UniqueValueKey candidate : sameHash(key)) {
                    if (candidate.equals(key)) {
                        return key;
                    }
                }
            }
            return null;
        }

        boolean isEmpty() {
            return byHash.isEmpty();
        }
    }

    /**
     * Hash consistent with {@link #uniqueValuesEqual}: values it treats as equal hash equally. Numbers hash by value
     * across types (1, 1L, 1.0 and Decimal128 1 collide), every zero — including Decimal128 negative zero, which has
     * no BigDecimal form — hashes to 0, and strings follow the index collation.
     */
    private static int uniqueHash(final Object value, final CollationSupport.Config collation) {
        if (value == null) {
            return 0;
        }
        if (value instanceof Number number) {
            return number.doubleValue() == 0.0 ? 0 : MongoValueComparator.hash(number);
        }
        if (value instanceof String string) {
            return collation.equalityHash(string);
        }
        if (value instanceof Map<?, ?> map) {
            int hash = 0;
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                hash += Objects.hashCode(entry.getKey()) ^ uniqueHash(entry.getValue(), collation);
            }
            return hash;
        }
        if (value instanceof List<?> list) {
            int hash = 1;
            for (final Object item : list) {
                hash = 31 * hash + uniqueHash(item, collation);
            }
            return hash;
        }
        if (value.getClass().isArray()) {
            int hash = 1;
            final int length = java.lang.reflect.Array.getLength(value);
            for (int index = 0; index < length; index++) {
                hash = 31 * hash + uniqueHash(java.lang.reflect.Array.get(value, index), collation);
            }
            return hash;
        }
        return Objects.hashCode(value);
    }

    private static boolean uniqueValuesEqual(
            final Object left, final Object right, final CollationSupport.Config collation) {
        return MongoValueComparator.sameType(left, right) && MongoValueComparator.compare(left, right, collation) == 0;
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
