package org.jongodb.command;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.jongodb.engine.CollationSupport;

/**
 * The {@code hint}, {@code min} and {@code max} options. Every read here is a full scan, so a hint never changes
 * speed, but it does change results: an unknown index is an error, the documents come back in index order when no sort
 * is given, and {@code min}/{@code max} bound that index.
 */
record IndexHint(BsonDocument indexKey, int naturalDirection) {
    private static final IndexHint NONE = new IndexHint(null, 1);

    /** Resolves the command's hint. A collection that does not exist accepts any hint, as on the server. */
    static IndexHint resolve(
            final CommandStore store, final String database, final String collection, final BsonDocument command) {
        final BsonValue hint = command.get("hint");
        if (hint == null || (hint.isDocument() && hint.asDocument().isEmpty())) {
            return NONE;
        }
        if (hint.isDocument() && hint.asDocument().containsKey("$natural")) {
            final Long direction = CrudCommandOptionValidator.readIntegralLong(hint.asDocument().get("$natural"));
            if (direction == null || Math.abs(direction) != 1 || hint.asDocument().size() != 1) {
                throw new IllegalArgumentException("$natural hint must be 1 or -1 and the only field");
            }
            return new IndexHint(null, direction.intValue());
        }
        if (hint.isString() && "$natural".equals(hint.asString().getValue())) {
            return NONE;
        }
        final List<CommandStore.IndexMetadata> indexes = store.listIndexes(database, collection);
        if (indexes.isEmpty()) {
            return NONE;
        }
        for (final CommandStore.IndexMetadata index : indexes) {
            final boolean named = hint.isString()
                    ? index.name().equals(hint.asString().getValue())
                    : sameKey(index.key(), hint.asDocument());
            if (named) {
                return new IndexHint(index.key(), 1);
            }
        }
        throw new IllegalArgumentException(
                "error processing query: ns=" + database + "." + collection
                        + " planner returned error :: caused by :: hint provided does not correspond to an existing index");
    }

    // {a: 1} and {a: 1.0} name the same index; field order matters.
    private static boolean sameKey(final BsonDocument index, final BsonDocument hint) {
        if (!new ArrayList<>(index.keySet()).equals(new ArrayList<>(hint.keySet()))) {
            return false;
        }
        for (final String field : index.keySet()) {
            final BsonValue left = index.get(field);
            final BsonValue right = hint.get(field);
            final boolean same = left.isNumber() && right.isNumber()
                    ? left.asNumber().doubleValue() == right.asNumber().doubleValue()
                    : left.equals(right);
            if (!same) {
                return false;
            }
        }
        return true;
    }

    /** Orders matched documents the way the hinted scan would return them, dropping those outside min and max. */
    List<BsonDocument> scanOrder(
            final List<BsonDocument> documents,
            final BsonValue min,
            final BsonValue max,
            final CollationSupport.Config collation) {
        if (indexKey == null) {
            if (naturalDirection > 0) {
                return documents;
            }
            final List<BsonDocument> reversed = new ArrayList<>(documents);
            Collections.reverse(reversed);
            return reversed;
        }
        final DocumentOrder order = DocumentOrder.ofIndex(indexKey, collation);
        final List<BsonValue> lower = bound("min", min);
        final List<BsonValue> upper = bound("max", max);
        final List<BsonDocument> inRange = new ArrayList<>(documents.size());
        for (final BsonDocument document : documents) {
            if ((lower == null || order.compareToBound(document, lower) >= 0)
                    && (upper == null || order.compareToBound(document, upper) < 0)) {
                inRange.add(document);
            }
        }
        return order.sort(inRange);
    }

    private List<BsonValue> bound(final String option, final BsonValue value) {
        if (value == null || value.asDocument().isEmpty()) {
            return null;
        }
        final BsonDocument bound = value.asDocument();
        if (!new ArrayList<>(bound.keySet()).equals(new ArrayList<>(indexKey.keySet()))) {
            throw new IllegalArgumentException(
                    option + "() fields must match the hinted index key pattern " + indexKey.toJson());
        }
        return new ArrayList<>(bound.values());
    }
}
