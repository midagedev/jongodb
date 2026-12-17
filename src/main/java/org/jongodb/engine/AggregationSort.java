package org.jongodb.engine;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;

/**
 * Sort pattern shared by {@code $sort}, {@code $setWindowFields}, {@code $fill} and the {@code $top} family. A
 * document holding arrays sorts by the key of the element that comes first in the requested order.
 */
final class AggregationSort {
    /** Sort value of an empty array; it orders before {@code null}. */
    private static final Object EMPTY_ARRAY = new Object();

    record Key(String path, int direction) {}

    private record Keyed(Object[] key, Document document) {}

    private final List<Key> keys;
    private final CollationSupport.Config collation;

    private AggregationSort(final List<Key> keys, final CollationSupport.Config collation) {
        this.keys = keys;
        this.collation = collation;
    }

    static AggregationSort parse(
            final Object definition, final String context, final CollationSupport.Config collation) {
        if (!(definition instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(context + " must be a document");
        }
        if (map.isEmpty()) {
            throw new IllegalArgumentException(context + " must have at least one sort key");
        }
        final List<Key> keys = new ArrayList<>(map.size());
        for (final Map.Entry<?, ?> entry : map.entrySet()) {
            if (entry.getValue() instanceof Map<?, ?>) {
                throw new UnsupportedFeatureException(
                        "aggregation.sort.meta", context + " by $meta is not supported");
            }
            if (!(entry.getValue() instanceof Number number)
                    || (number.doubleValue() != 1d && number.doubleValue() != -1d)) {
                throw new IllegalArgumentException(
                        context + " key ordering must be 1 (for ascending) or -1 (for descending)");
            }
            final String path = String.valueOf(entry.getKey());
            AggregationProjection.requireFieldPath(path, context);
            keys.add(new Key(path, number.intValue()));
        }
        return new AggregationSort(List.copyOf(keys), collation);
    }

    List<Key> keys() {
        return keys;
    }

    /** Returns the documents in order; equal keys keep their input order. */
    List<Document> sort(final List<Document> documents) {
        final List<Keyed> keyed = new ArrayList<>(documents.size());
        for (final Document document : documents) {
            keyed.add(new Keyed(sortKey(document), document));
        }
        keyed.sort((left, right) -> compare(left.key(), right.key()));
        final List<Document> sorted = new ArrayList<>(keyed.size());
        for (final Keyed entry : keyed) {
            sorted.add(entry.document());
        }
        return sorted;
    }

    private Object[] sortKey(final Document document) {
        final Object[] values = new Object[keys.size()];
        final String[][] paths = new String[keys.size()][];
        for (int index = 0; index < values.length; index++) {
            values[index] = document;
            paths[index] = keys.get(index).path().split("\\.");
        }
        final List<Object[]> candidates = new ArrayList<>(1);
        expand(values, new int[values.length], paths, candidates);
        Object[] selected = candidates.get(0);
        for (int index = 1; index < candidates.size(); index++) {
            if (compare(candidates.get(index), selected) < 0) {
                selected = candidates.get(index);
            }
        }
        return selected;
    }

    // Walks all paths together so that keys below the same array are read from the same element. A position of -1
    // marks a key whose value is final.
    private static void expand(
            final Object[] values, final int[] positions, final String[][] paths, final List<Object[]> candidates) {
        List<?> array = null;
        for (int index = 0; index < values.length; index++) {
            while (positions[index] >= 0) {
                final Object value = values[index];
                final boolean atEnd = positions[index] == paths[index].length;
                if (value instanceof List<?> list) {
                    final int element = atEnd ? -1 : arrayPosition(paths[index][positions[index]]);
                    if (element >= 0 && element < list.size()) {
                        values[index] = list.get(element);
                        positions[index]++;
                        continue;
                    }
                    if (array != null && array != list) {
                        throw new IllegalArgumentException("cannot sort with keys that are parallel arrays");
                    }
                    array = list;
                    break;
                }
                if (atEnd) {
                    positions[index] = -1;
                } else if (value instanceof Map<?, ?> map) {
                    values[index] = map.get(paths[index][positions[index]]);
                    positions[index]++;
                } else {
                    values[index] = null;
                    positions[index] = -1;
                }
            }
        }
        if (array == null) {
            candidates.add(values);
            return;
        }
        for (final Object element : array.isEmpty() ? java.util.Collections.singletonList(EMPTY_ARRAY) : array) {
            final Object[] elementValues = values.clone();
            final int[] elementPositions = positions.clone();
            for (int index = 0; index < values.length; index++) {
                if (positions[index] < 0) {
                    continue;
                }
                if (positions[index] == paths[index].length) {
                    elementValues[index] = element;
                    elementPositions[index] = -1;
                } else {
                    elementValues[index] = element instanceof Map<?, ?> ? element : null;
                    elementPositions[index] = element instanceof Map<?, ?> ? positions[index] : -1;
                }
            }
            expand(elementValues, elementPositions, paths, candidates);
        }
    }

    static int arrayPosition(final String segment) {
        if (segment.isEmpty() || segment.length() > 9) {
            return -1;
        }
        for (int index = 0; index < segment.length(); index++) {
            if (segment.charAt(index) < '0' || segment.charAt(index) > '9') {
                return -1;
            }
        }
        return Integer.parseInt(segment);
    }

    private int compare(final Object[] left, final Object[] right) {
        for (int index = 0; index < left.length; index++) {
            final int compared = compareKeyValues(left[index], right[index]);
            if (compared != 0) {
                return keys.get(index).direction() * compared;
            }
        }
        return 0;
    }

    private int compareKeyValues(final Object left, final Object right) {
        if (left == EMPTY_ARRAY || right == EMPTY_ARRAY) {
            if (left == right) {
                return 0;
            }
            final Object other = left == EMPTY_ARRAY ? right : left;
            final int emptyFirst = other instanceof org.bson.types.MinKey ? 1 : -1;
            return left == EMPTY_ARRAY ? emptyFirst : -emptyFirst;
        }
        return MongoValueComparator.compare(left, right, collation);
    }
}
