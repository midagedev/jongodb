package org.jongodb.engine;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

/**
 * The keys of a collection's unique indexes, held in hash maps: a write looks its own keys up instead of scanning the
 * collection, and an equality condition on a unique field finds its document directly. The maps are built from the
 * documents on first use and kept up to date by {@link #added} and {@link #removed}; a change of the whole collection
 * or of its indexes calls {@link #invalidate}.
 */
final class UniqueIndexes {
    private final Map<String, Map<UniqueValueKey, Document>> ownersByIndex = new HashMap<>();
    /** Indexes whose map another instance also uses; it is copied before the first change. */
    private final Set<String> shared = new HashSet<>();

    void invalidate() {
        ownersByIndex.clear();
        shared.clear();
    }

    /** The keys for a copy of the collection that holds the same document objects. */
    UniqueIndexes share() {
        final UniqueIndexes copy = new UniqueIndexes();
        copy.ownersByIndex.putAll(ownersByIndex);
        copy.shared.addAll(ownersByIndex.keySet());
        shared.addAll(ownersByIndex.keySet());
        return copy;
    }

    /** Builds all maps now, for a caller that changes keys before the documents. */
    void build(final List<Document> documents, final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            if (enforcesUniqueness(index)) {
                owners(index, documents);
            }
        }
    }

    private Map<UniqueValueKey, Document> changeable(final IndexMetadata index) {
        if (shared.remove(index.name())) {
            ownersByIndex.computeIfPresent(index.name(), (name, owners) -> new HashMap<>(owners));
        }
        return ownersByIndex.get(index.name());
    }

    /**
     * Fails if {@code candidate} could not be stored next to {@code documents}. {@code replaced} is the stored
     * document it takes the place of, or null for an insert.
     */
    void requireInsertable(
            final String collection,
            final Document candidate,
            final Document replaced,
            final List<Document> documents,
            final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            requireIndexable(List.of(candidate), index);
            if (!enforcesUniqueness(index)) {
                continue;
            }
            final Map<UniqueValueKey, Document> owners = owners(index, documents);
            for (final UniqueValueKey key : uniqueKeysOf(candidate, index, indexCollation(index))) {
                final Document owner = owners.get(key);
                if (owner != null && owner != replaced) {
                    throw duplicate(collection, index, key);
                }
            }
        }
    }

    /** Records a document that {@link #requireInsertable} accepted. */
    void added(final Document document, final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            final Map<UniqueValueKey, Document> owners = changeable(index);
            if (owners != null) {
                for (final UniqueValueKey key : uniqueKeysOf(document, index, indexCollation(index))) {
                    owners.put(key, document);
                }
            }
        }
    }

    /** Forgets a stored document. */
    void removed(final Document document, final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            final Map<UniqueValueKey, Document> owners = changeable(index);
            if (owners != null) {
                for (final UniqueValueKey key : uniqueKeysOf(document, index, indexCollation(index))) {
                    owners.remove(key, document);
                }
            }
        }
    }

    /**
     * The documents that can match {@code filter}: the owners of the values that an equality or {@code $in} condition
     * on a unique field names, in the order of those values like the server's index scan, or else all documents in
     * collection order. The caller still has to match them.
     */
    List<Document> candidates(
            final Document filter,
            final CollationSupport.Config collation,
            final List<Document> documents,
            final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            if (!enforcesUniqueness(index)
                    || index.partialFilterExpression() != null
                    || index.uniqueFieldPaths().size() != 1
                    || !filter.containsKey(index.uniqueFieldPaths().get(0))
                    || hasArrayPosition(index.uniqueFieldPaths().get(0))) {
                continue;
            }
            final CollationSupport.Config indexCollation = indexCollation(index);
            final boolean comparesText = collation.isSimple() && indexCollation.isSimple();
            final List<?> values = namedValues(filter.get(index.uniqueFieldPaths().get(0)), comparesText);
            if (values == null) {
                continue;
            }
            final Map<UniqueValueKey, Document> owners = owners(index, documents);
            final Set<Document> found = Collections.newSetFromMap(new IdentityHashMap<>());
            final List<Document> ordered = new ArrayList<>(values.size());
            if (values.size() > 1) {
                values.sort((left, right) -> MongoValueComparator.compare(left, right, indexCollation));
                if (isDescending(index)) {
                    Collections.reverse(values);
                }
            }
            for (final Object value : values) {
                final Document owner = owners.get(new UniqueValueKey(new Object[] {value}, indexCollation));
                if (owner != null && found.add(owner)) {
                    ordered.add(owner);
                }
            }
            return ordered;
        }
        return documents;
    }

    /** The values the condition compares the field with, or null when it is not a plain equality or {@code $in}. */
    private static List<?> namedValues(final Object condition, final boolean comparesText) {
        if (condition instanceof Map<?, ?> operators && operators.size() == 1) {
            if (operators.get("$in") instanceof Collection<?> values) {
                return values.stream().allMatch(value -> isLookupValue(value, comparesText))
                        ? new ArrayList<>(values)
                        : null;
            }
            if (operators.containsKey("$eq")) {
                return isLookupValue(operators.get("$eq"), comparesText) ? List.of(operators.get("$eq")) : null;
            }
        }
        return isLookupValue(condition, comparesText) ? List.of(condition) : null;
    }

    // Other types, null, and arrays match in ways a single index key does not express.
    private static boolean isLookupValue(final Object value, final boolean comparesText) {
        if (value instanceof Map<?, ?> map) {
            return comparesText
                    && !map.isEmpty()
                    && map.entrySet().stream()
                            .allMatch(entry -> !String.valueOf(entry.getKey()).startsWith("$")
                                    && isLookupValue(entry.getValue(), true));
        }
        if (value instanceof String) {
            return comparesText;
        }
        if (value instanceof Number number) {
            return !Double.isNaN(number.doubleValue());
        }
        return value instanceof ObjectId
                || value instanceof UUID
                || value instanceof Boolean
                || value instanceof Date;
    }

    private static boolean isDescending(final IndexMetadata index) {
        return index.key().values().iterator().next() instanceof Number direction && direction.doubleValue() < 0;
    }

    private static boolean hasArrayPosition(final String path) {
        for (final String segment : path.split("\\.", -1)) {
            if (!segment.isEmpty() && Character.isDigit(segment.charAt(0))) {
                return true;
            }
        }
        return false;
    }

    private Map<UniqueValueKey, Document> owners(final IndexMetadata index, final List<Document> documents) {
        return ownersByIndex.computeIfAbsent(index.name(), ignored -> {
            final Map<UniqueValueKey, Document> owners = new HashMap<>(documents.size() * 4 / 3 + 1);
            for (final Document document : documents) {
                for (final UniqueValueKey key : uniqueKeysOf(document, index, indexCollation(index))) {
                    owners.put(key, document);
                }
            }
            return owners;
        });
    }

    /** Checks every unique index over the whole candidate collection; used where no prior state can be trusted. */
    static void requireUnique(
            final String collection, final List<Document> candidateDocuments, final Iterable<IndexMetadata> indexes) {
        for (final IndexMetadata index : indexes) {
            requireIndexable(candidateDocuments, index);
            if (!enforcesUniqueness(index)) {
                continue;
            }
            final CollationSupport.Config collation = indexCollation(index);
            final Map<UniqueValueKey, Document> seen = new HashMap<>();
            for (final Document document : candidateDocuments) {
                for (final UniqueValueKey key : uniqueKeysOf(document, index, collation)) {
                    final Document owner = seen.putIfAbsent(key, document);
                    if (owner != null && owner != document) {
                        throw duplicate(collection, index, key);
                    }
                }
            }
        }
    }

    private static void requireIndexable(final List<Document> documents, final IndexMetadata index) {
        if (index.key().size() < 2) {
            return;
        }
        for (final Document document : documents) {
            if (index.partialFilterExpression() == null
                    || QueryMatcher.matches(document, index.partialFilterExpression())) {
                IndexKeyPaths.rejectParallelArrays(document, index.key().keySet());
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
            final CollationSupport.Config collation) {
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
        appendKeyCombinations(pathValues, 0, new Object[paths.size()], index.sparse(), collation, keys);
        return keys;
    }

    private static void appendKeyCombinations(
            final List<List<Object>> pathValues,
            final int depth,
            final Object[] combination,
            final boolean sparse,
            final CollationSupport.Config collation,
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
                keys.add(new UniqueValueKey(values, collation));
            }
            return;
        }
        for (final Object value : pathValues.get(depth)) {
            combination[depth] = value;
            appendKeyCombinations(pathValues, depth + 1, combination, sparse, collation, keys);
        }
    }

    /** The error for {@code $merge} with {@code whenMatched: "fail"}, which inserts and finds the key taken. */
    static DuplicateKeyException duplicate(final String collection, final List<String> paths, final Document stored) {
        final Document key = new Document();
        final Document keyValue = new Document();
        for (final String path : paths) {
            key.append(path, 1);
            keyValue.append(path, IndexKeyPaths.values(stored, path).get(0));
        }
        final String index = paths.equals(List.of("_id")) ? "_id_" : String.join("_1_", paths) + "_1";
        return duplicate(collection, index, key, keyValue);
    }

    private static DuplicateKeyException duplicate(
            final String collection, final IndexMetadata index, final UniqueValueKey key) {
        final Document keyValue = new Document();
        for (int i = 0; i < index.uniqueFieldPaths().size(); i++) {
            keyValue.append(index.uniqueFieldPaths().get(i), key.values[i]);
        }
        return duplicate(collection, index.name(), index.key(), keyValue);
    }

    private static DuplicateKeyException duplicate(
            final String collection, final String index, final Document key, final Document keyValue) {
        return new DuplicateKeyException(
                "E11000 duplicate key error" + (collection == null ? "" : " collection: " + collection) + " index: "
                        + index + " dup key: " + UpdateTree.describe(keyValue),
                key,
                keyValue);
    }

    private static final class UniqueValueKey {
        private final Object[] values;
        private final CollationSupport.Config collation;
        private final int hash;

        private UniqueValueKey(final Object[] values, final CollationSupport.Config collation) {
            this.values = values == null ? new Object[0] : values;
            this.collation = Objects.requireNonNull(collation, "collation");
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
}
