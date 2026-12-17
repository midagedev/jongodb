package org.jongodb.engine;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.bson.BsonUndefined;

/**
 * Resolves an index key path the way MongoDB generates multikey index entries: an array met along the path yields
 * one value per element, a numeric segment addresses an array position, and an element without the remaining path
 * yields {@link #MISSING}.
 */
final class IndexKeyPaths {
    /** Marks a value absent from the document, as opposed to an explicit {@code null}. */
    static final Object MISSING = new Object() {
        @Override
        public String toString() {
            return "MISSING";
        }
    };

    private IndexKeyPaths() {}

    /** Returns the values the path contributes to index keys; never empty. */
    static List<Object> values(final Map<?, ?> document, final String path) {
        final List<Object> values = new ArrayList<>(1);
        collect(document, path.split("\\.", -1), 0, values);
        return values;
    }

    private static void collect(final Object current, final String[] segments, final int index, final List<Object> out) {
        if (index == segments.length) {
            if (current instanceof List<?> list) {
                if (list.isEmpty()) {
                    // Not null: a unique index accepts both [] and null.
                    out.add(new BsonUndefined());
                } else {
                    out.addAll(list);
                }
            } else {
                out.add(current);
            }
            return;
        }
        final String segment = segments[index];
        if (current instanceof Map<?, ?> map) {
            if (!map.containsKey(segment)) {
                out.add(MISSING);
                return;
            }
            collect(map.get(segment), segments, index + 1, out);
            return;
        }
        if (current instanceof List<?> list) {
            final int position = arrayPosition(segment);
            if (position >= 0 && position < list.size()) {
                collect(list.get(position), segments, index + 1, out);
                return;
            }
            if (list.isEmpty()) {
                out.add(MISSING);
                return;
            }
            for (final Object element : list) {
                if (element instanceof Map<?, ?>) {
                    collect(element, segments, index, out);
                } else {
                    // Scalars and nested arrays have no sub-path; MongoDB does not descend into nested arrays.
                    out.add(MISSING);
                }
            }
            return;
        }
        out.add(MISSING);
    }

    /** A compound index cannot hold the combinations of two independent arrays in one document. */
    static void rejectParallelArrays(final Map<?, ?> document, final Iterable<String> paths) {
        final List<String[]> segments = new ArrayList<>();
        for (final String path : paths) {
            segments.add(path.split("\\.", -1));
        }
        rejectParallelArrays(document, segments);
    }

    private static void rejectParallelArrays(final Map<?, ?> document, final List<String[]> paths) {
        List<?> array = null;
        String arrayField = null;
        final List<String[]> belowArray = new ArrayList<>();
        for (final String[] path : paths) {
            Object current = document;
            int depth = 0;
            while (depth < path.length && current instanceof Map<?, ?> map) {
                current = map.get(path[depth++]);
            }
            if (!(current instanceof List<?> found)) {
                continue;
            }
            if (array != null && array != found) {
                throw ServerErrorException.of(
                        171,
                        "CannotIndexParallelArrays",
                        "cannot index parallel arrays [" + path[depth - 1] + "] [" + arrayField + "]");
            }
            array = found;
            arrayField = path[depth - 1];
            if (depth < path.length) {
                belowArray.add(Arrays.copyOfRange(path, depth, path.length));
            }
        }
        if (array == null || belowArray.size() < 2) {
            return;
        }
        for (final Object element : array) {
            if (element instanceof Map<?, ?> map) {
                rejectParallelArrays(map, belowArray);
            }
        }
    }

    private static int arrayPosition(final String segment) {
        if (segment.isEmpty() || segment.length() > 9) {
            return -1;
        }
        for (int i = 0; i < segment.length(); i++) {
            final char c = segment.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
        }
        return Integer.parseInt(segment);
    }
}
