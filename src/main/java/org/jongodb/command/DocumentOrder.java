package org.jongodb.command;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.bson.BsonDocument;
import org.bson.BsonNull;
import org.bson.BsonUndefined;
import org.bson.BsonValue;
import org.jongodb.engine.BsonOrder;
import org.jongodb.engine.CollationSupport;

/**
 * Order of documents under a sort specification or an index key. An array contributes its lowest element to an
 * ascending key and its highest to a descending one, as an index scan would meet it.
 */
final class DocumentOrder {
    private final List<Key> keys;
    private final CollationSupport.Config collation;

    private DocumentOrder(final List<Key> keys, final CollationSupport.Config collation) {
        this.keys = keys;
        this.collation = collation;
    }

    /** Reads a {@code sort} document; {@code $natural} is not a key and is left to the caller. */
    static DocumentOrder ofSort(final BsonDocument sort, final CollationSupport.Config collation) {
        final List<Key> keys = new ArrayList<>(sort.size());
        for (final Map.Entry<String, BsonValue> entry : sort.entrySet()) {
            final Long direction = CrudCommandOptionValidator.readIntegralLong(entry.getValue());
            if (direction == null) {
                throw new IllegalArgumentException("sort directions must be integers");
            }
            if (direction != 1L && direction != -1L) {
                throw new IllegalArgumentException("sort directions must be 1 or -1");
            }
            keys.add(new Key(entry.getKey().split("\\.", -1), direction.intValue()));
        }
        return new DocumentOrder(keys, collation);
    }

    /** Reads an index key; non-numeric kinds ({@code "hashed"}, {@code "text"}) order ascending. */
    static DocumentOrder ofIndex(final BsonDocument indexKey, final CollationSupport.Config collation) {
        final List<Key> keys = new ArrayList<>(indexKey.size());
        for (final Map.Entry<String, BsonValue> entry : indexKey.entrySet()) {
            final BsonValue value = entry.getValue();
            final boolean descending = value.isNumber() && value.asNumber().doubleValue() < 0;
            keys.add(new Key(entry.getKey().split("\\.", -1), descending ? -1 : 1));
        }
        return new DocumentOrder(keys, collation);
    }

    List<BsonDocument> sort(final List<BsonDocument> documents) {
        if (keys.isEmpty() || documents.size() < 2) {
            return documents;
        }
        final List<Keyed> keyed = new ArrayList<>(documents.size());
        for (final BsonDocument document : documents) {
            keyed.add(new Keyed(document, keyOf(document)));
        }
        keyed.sort(Comparator.comparing(Keyed::key, this::compareKeys));
        final List<BsonDocument> sorted = new ArrayList<>(documents.size());
        for (final Keyed entry : keyed) {
            sorted.add(entry.document());
        }
        return sorted;
    }

    /** Compares a document's key with an explicit bound such as the one {@code min} and {@code max} give. */
    int compareToBound(final BsonDocument document, final List<BsonValue> bound) {
        return compareKeys(keyOf(document), bound);
    }

    private int compareKeys(final List<BsonValue> left, final List<BsonValue> right) {
        for (int index = 0; index < keys.size(); index++) {
            final int compared = BsonOrder.compare(left.get(index), right.get(index), collation);
            if (compared != 0) {
                return keys.get(index).direction() * Integer.signum(compared);
            }
        }
        return 0;
    }

    private List<BsonValue> keyOf(final BsonDocument document) {
        final List<BsonValue> values = new ArrayList<>(keys.size());
        for (final Key key : keys) {
            final List<BsonValue> candidates = new ArrayList<>();
            collect(document, key.segments(), 0, candidates);
            BsonValue selected = candidates.get(0);
            for (final BsonValue candidate : candidates) {
                if (key.direction() * BsonOrder.compare(candidate, selected, collation) < 0) {
                    selected = candidate;
                }
            }
            values.add(selected);
        }
        return values;
    }

    // Always adds at least one value: whatever the path does not reach counts as null.
    private static void collect(
            final BsonValue current, final String[] segments, final int index, final List<BsonValue> out) {
        if (index == segments.length) {
            if (current == null) {
                out.add(BsonNull.VALUE);
            } else if (!current.isArray()) {
                out.add(current);
            } else if (current.asArray().isEmpty()) {
                out.add(new BsonUndefined());
            } else {
                out.addAll(current.asArray());
            }
            return;
        }
        if (current != null && current.isDocument()) {
            collect(current.asDocument().get(segments[index]), segments, index + 1, out);
            return;
        }
        if (current == null || !current.isArray() || current.asArray().isEmpty()) {
            out.add(BsonNull.VALUE);
            return;
        }
        final int position = arrayPosition(segments[index]);
        if (position >= 0 && current.asArray().stream()
                .noneMatch(item -> item.isDocument() && item.asDocument().containsKey(segments[index]))) {
            final BsonValue item = position < current.asArray().size() ? current.asArray().get(position) : null;
            if (item != null && item.isArray() && index + 1 == segments.length) {
                // An array reached by its position is one value, not a list of candidates.
                out.add(item);
            } else {
                collect(item, segments, index + 1, out);
            }
            return;
        }
        for (final BsonValue item : current.asArray()) {
            if (item.isDocument()) {
                collect(item, segments, index, out);
            } else {
                out.add(BsonNull.VALUE);
            }
        }
    }

    static int arrayPosition(final String segment) {
        if (segment.isEmpty() || segment.length() > 9 || !segment.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return -1;
        }
        return Integer.parseInt(segment);
    }

    private record Key(String[] segments, int direction) {}

    private record Keyed(BsonDocument document, List<BsonValue> key) {}
}
