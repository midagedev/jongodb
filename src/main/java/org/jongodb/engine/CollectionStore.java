package org.jongodb.engine;

import java.util.List;
import org.bson.Document;

/**
 * Storage contract for a single namespace.
 */
public interface CollectionStore {
    void insertMany(List<Document> documents);

    /** Inserts documents; {@code bypassDocumentValidation} skips the collection validator for this write. */
    default void insertMany(final List<Document> documents, final boolean bypassDocumentValidation) {
        insertMany(documents);
    }

    /** Replaces the whole contents, as {@code $out} does; a rejected document leaves the collection untouched. */
    default void replaceAll(final List<Document> documents, final boolean bypassDocumentValidation) {
        throw new UnsupportedOperationException("replaceAll is not supported");
    }

    /** Writes the results of a pipeline into this collection as its {@code $merge} stage says. */
    default void merge(final List<Document> results, final MergeStage stage, final boolean bypassDocumentValidation) {
        throw new UnsupportedFeatureException("aggregation.stage.$merge", "$merge is not supported by this store");
    }

    default CollectionOptions options() {
        return CollectionOptions.NONE;
    }

    /** Applies the non-null options on top of the current ones; an empty validator removes the validator. */
    default void modifyOptions(final CollectionOptions changes) {
        throw new UnsupportedOperationException("modifyOptions is not supported");
    }

    CreateIndexesResult createIndexes(List<IndexDefinition> indexes);

    List<IndexDefinition> listIndexes();

    /** Removes the named indexes; the {@code _id_} index is never removed. */
    default void dropIndexes(final List<String> names) {
        throw new UnsupportedOperationException("dropIndexes is not supported");
    }

    /** Changes the TTL of an index in place and returns the previous value ({@code null} when it had none). */
    default Long modifyIndexTtl(final String name, final Long expireAfterSeconds) {
        throw new UnsupportedOperationException("modifyIndexTtl is not supported");
    }

    List<Document> findAll();

    /**
     * Streaming-style namespace scan hook for aggregate/read paths that should avoid eager full-copy materialization.
     * The documents may be the stored ones, so callers must not modify them.
     */
    default Iterable<Document> scanAll() {
        return findAll();
    }

    /**
     * The documents that match, like {@link #find(Document, CollationSupport.Config)}, but possibly the stored ones:
     * callers must not modify them.
     */
    default List<Document> scan(final Document filter, final CollationSupport.Config collation) {
        return find(filter, collation);
    }

    /** All documents that can match {@code filter}, and maybe others; callers must not modify them. */
    default Iterable<Document> scanCandidates(final Document filter, final CollationSupport.Config collation) {
        return scanAll();
    }

    List<Document> find(Document filter);

    default List<Document> find(final Document filter, final CollationSupport.Config collation) {
        return find(filter);
    }

    default List<Document> aggregate(final List<Document> pipeline) {
        throw new UnsupportedOperationException("aggregate is not supported");
    }

    UpdateManyResult update(Document filter, Document update, boolean multi, boolean upsert);

    default UpdateManyResult update(
            final Document filter,
            final Document update,
            final boolean multi,
            final boolean upsert,
            final List<Document> arrayFilters) {
        if (arrayFilters != null && !arrayFilters.isEmpty()) {
            throw new IllegalArgumentException("arrayFilters is not supported yet");
        }
        return update(filter, update, multi, upsert);
    }

    default UpdateManyResult update(
            final Document filter,
            final Document update,
            final boolean multi,
            final boolean upsert,
            final WriteOptions options) {
        return update(filter, update, multi, upsert, options.arrayFilters());
    }

    default UpdateManyResult updateMany(final Document filter, final Document update) {
        return update(filter, update, true, false);
    }

    default UpdateManyResult updatePipeline(
            final Document filter,
            final List<Document> pipeline,
            final boolean multi,
            final boolean upsert) {
        throw new IllegalArgumentException("aggregation-pipeline updates are not supported yet");
    }

    default UpdateManyResult updatePipeline(
            final Document filter,
            final List<Document> pipeline,
            final boolean multi,
            final boolean upsert,
            final WriteOptions options) {
        return updatePipeline(filter, pipeline, multi, upsert);
    }

    DeleteManyResult deleteMany(Document filter);

    default DeleteManyResult deleteMany(final Document filter, final CollationSupport.Config collation) {
        return deleteMany(filter);
    }

    /**
     * @param selectedBy the query that has already chosen the document, for a write whose filter only names it by
     *     {@code _id} (findAndModify). {@code $} in a path follows this query, and the collation then applies to it
     *     instead of the filter. Null when the filter itself is the query.
     */
    record WriteOptions(
            List<Document> arrayFilters,
            CollationSupport.Config collation,
            Document selectedBy,
            boolean bypassDocumentValidation) {
        public static final WriteOptions DEFAULTS = new WriteOptions(List.of(), CollationSupport.Config.simple(), null, false);

        CollationSupport.Config filterCollation() {
            return selectedBy == null ? collation : CollationSupport.Config.simple();
        }
    }

    /** @param options settings kept for {@code listIndexes} only, such as {@code hidden} or text weights; may be null */
    record IndexDefinition(
            String name,
            Document key,
            boolean unique,
            boolean sparse,
            Document partialFilterExpression,
            Document collation,
            Long expireAfterSeconds,
            Document options) {
        public IndexDefinition {
            key = key == null ? null : DocumentCopies.copy(key);
            partialFilterExpression =
                    partialFilterExpression == null ? null : DocumentCopies.copy(partialFilterExpression);
            collation = collation == null ? null : DocumentCopies.copy(collation);
            options = options == null ? null : DocumentCopies.copy(options);
        }

        public IndexDefinition(final String name, final Document key, final boolean unique) {
            this(name, key, unique, false, null, null, null, null);
        }

        public IndexDefinition(
                final String name,
                final Document key,
                final boolean unique,
                final boolean sparse,
                final Document partialFilterExpression,
                final Long expireAfterSeconds) {
            this(name, key, unique, sparse, partialFilterExpression, null, expireAfterSeconds, null);
        }

        public IndexDefinition(
                final String name,
                final Document key,
                final boolean unique,
                final boolean sparse,
                final Document partialFilterExpression,
                final Document collation,
                final Long expireAfterSeconds) {
            this(name, key, unique, sparse, partialFilterExpression, collation, expireAfterSeconds, null);
        }
    }

    /**
     * Collection options as the client gave them. A null validation component was never set, which
     * {@code listCollections} reports by leaving it out; {@code strict} and {@code error} then apply. {@code storage}
     * holds {@code capped}, {@code size}, {@code max}, {@code collation}, {@code viewOn} and {@code pipeline}.
     */
    record CollectionOptions(
            Document validator, String validationLevel, String validationAction, Document storage) {
        public static final CollectionOptions NONE = new CollectionOptions(null, null, null);

        public CollectionOptions {
            validator = validator == null ? null : DocumentCopies.copy(validator);
            storage = storage == null ? new Document() : DocumentCopies.copy(storage);
        }

        public CollectionOptions(
                final Document validator, final String validationLevel, final String validationAction) {
            this(validator, validationLevel, validationAction, null);
        }

        /** The collection a view reads, or null for a collection. */
        public String viewOn() {
            return storage.getString("viewOn");
        }

        public boolean capped() {
            return Boolean.TRUE.equals(storage.get("capped"));
        }

        long cappedLimit(final String field) {
            return storage.get(field) instanceof Number limit && limit.longValue() > 0 ? limit.longValue() : Long.MAX_VALUE;
        }

        boolean enforced() {
            return validator != null && !"off".equals(validationLevel) && !"warn".equals(validationAction);
        }

        boolean moderate() {
            return "moderate".equals(validationLevel);
        }

        /** Checks the validator's syntax and drops an empty one, which the server stores as no validator. */
        CollectionOptions normalized() {
            if (validator == null) {
                return this;
            }
            FilterSyntax.requireValidValidator(validator);
            return validator.isEmpty()
                    ? new CollectionOptions(null, validationLevel, validationAction, storage)
                    : this;
        }

        /** A change to any validation option makes the defaults explicit, as {@code collMod} does. */
        CollectionOptions modifiedBy(final CollectionOptions changes) {
            final Document changedStorage = new Document(storage);
            changedStorage.putAll(changes.storage);
            if (changes.validator == null && changes.validationLevel == null && changes.validationAction == null) {
                return new CollectionOptions(validator, validationLevel, validationAction, changedStorage);
            }
            return new CollectionOptions(
                            changes.validator == null ? validator : changes.validator,
                            firstNonNull(changes.validationLevel, validationLevel, "strict"),
                            firstNonNull(changes.validationAction, validationAction, "error"),
                            changedStorage)
                    .normalized();
        }

        private static String firstNonNull(final String first, final String second, final String fallback) {
            return first != null ? first : second != null ? second : fallback;
        }
    }

    record CreateIndexesResult(int numIndexesBefore, int numIndexesAfter) {}
}
