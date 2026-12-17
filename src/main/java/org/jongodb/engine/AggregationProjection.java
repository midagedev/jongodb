package org.jongodb.engine;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;

/**
 * Field tree behind {@code $project}, {@code $addFields}/{@code $set} and {@code $unset}. Dotted paths and nested
 * specifications build the same tree, and every level maps over arrays, including arrays of arrays.
 */
final class AggregationProjection {
    private enum Mode {
        INCLUDE,
        EXCLUDE,
        ADD
    }

    private static final class Node {
        private final Map<String, Node> children = new LinkedHashMap<>();
        private final Set<String> projected = new HashSet<>();
        private final Map<String, Object> expressions = new HashMap<>();
        // Computed fields are written in specification order, after the fields taken from the input.
        private final Set<String> computedOrder = new LinkedHashSet<>();
    }

    private record Leaf(String path, Object value, boolean flag, boolean included) {}

    private final Mode mode;
    private final String stageName;
    private final Node root = new Node();

    private AggregationProjection(final Mode mode, final String stageName) {
        this.mode = mode;
        this.stageName = stageName;
    }

    /** Parses a {@code $project} specification. */
    static AggregationProjection project(final Map<?, ?> specification) {
        if (specification.isEmpty()) {
            throw new IllegalArgumentException("$project stage must not be empty");
        }
        final List<Leaf> leaves = new ArrayList<>();
        for (final Map.Entry<?, ?> entry : specification.entrySet()) {
            flattenProjection(String.valueOf(entry.getKey()), entry.getValue(), leaves);
        }

        Boolean excluding = null;
        for (final Leaf leaf : leaves) {
            if ("_id".equals(leaf.path()) && leaf.flag()) {
                continue;
            }
            final boolean excludes = leaf.flag() && !leaf.included();
            if (excluding != null && excluding != excludes) {
                throw new IllegalArgumentException("$project cannot mix inclusion and exclusion");
            }
            excluding = excludes;
        }
        boolean idSpecified = false;
        boolean idExcluded = false;
        for (final Leaf leaf : leaves) {
            idSpecified |= "_id".equals(leaf.path()) || leaf.path().startsWith("_id.");
            idExcluded |= "_id".equals(leaf.path()) && leaf.flag() && !leaf.included();
        }
        if (excluding == null) {
            excluding = idExcluded;
        }

        final AggregationProjection projection =
                new AggregationProjection(excluding ? Mode.EXCLUDE : Mode.INCLUDE, "$project");
        if (!excluding && !idSpecified) {
            projection.root.projected.add("_id");
        }
        for (final Leaf leaf : leaves) {
            if ("_id".equals(leaf.path()) && leaf.flag() && leaf.included() == excluding) {
                // _id: 0 in an inclusion and _id: 1 in an exclusion only restate that _id is handled apart.
                continue;
            }
            projection.add(leaf.path(), leaf.value(), !leaf.flag());
        }
        return projection;
    }

    /** Parses the assignments of {@code $addFields} or {@code $set}. */
    static AggregationProjection addFields(final Map<?, ?> specification, final String stageName) {
        final AggregationProjection projection = new AggregationProjection(Mode.ADD, stageName);
        for (final Map.Entry<?, ?> entry : specification.entrySet()) {
            projection.flattenAssignment(String.valueOf(entry.getKey()), entry.getValue());
        }
        return projection;
    }

    /** A projection that removes the given paths. */
    static AggregationProjection unset(final List<String> paths) {
        final AggregationProjection projection = new AggregationProjection(Mode.EXCLUDE, "$unset");
        for (final String path : paths) {
            projection.add(path, null, false);
        }
        return projection;
    }

    Document apply(final Document source) {
        Map<String, Object> output = source;
        if (mode != Mode.ADD) {
            output = applyProjections(root, source);
        }
        if (!root.computedOrder.isEmpty()) {
            output = applyExpressions(root, source, output);
        }
        return (Document) withoutMissing(output);
    }

    /** Sets {@code path} to an already computed value with {@code $addFields} semantics. */
    static Document withField(final Document source, final String path, final Object value) {
        final Map<String, Object> single = new LinkedHashMap<>(1);
        single.put(path, value);
        return withFields(source, single);
    }

    static Document withFields(final Document source, final Map<String, Object> values) {
        final AggregationProjection projection = new AggregationProjection(Mode.ADD, "$addFields");
        for (final Map.Entry<String, Object> entry : values.entrySet()) {
            projection.add(entry.getKey(), new Constant(entry.getValue()), true);
        }
        return projection.apply(source);
    }

    private record Constant(Object value) {}

    private static void flattenProjection(final String path, final Object value, final List<Leaf> leaves) {
        if (value instanceof Boolean included) {
            leaves.add(new Leaf(path, null, true, included));
            return;
        }
        if (value instanceof Number number) {
            leaves.add(new Leaf(path, null, true, !BsonNumbers.isZero(number)));
            return;
        }
        if (value instanceof Map<?, ?> nested && !isExpression(nested)) {
            if (nested.isEmpty()) {
                throw new IllegalArgumentException(
                        "An empty sub-projection is not a valid value. Found empty object at path " + path);
            }
            for (final Map.Entry<?, ?> entry : nested.entrySet()) {
                flattenProjection(path + "." + entry.getKey(), entry.getValue(), leaves);
            }
            return;
        }
        leaves.add(new Leaf(path, value, false, false));
    }

    private void flattenAssignment(final String path, final Object value) {
        if (value instanceof Map<?, ?> nested && !nested.isEmpty() && !isExpression(nested)) {
            for (final Map.Entry<?, ?> entry : nested.entrySet()) {
                final String name = String.valueOf(entry.getKey());
                if (name.indexOf('.') >= 0) {
                    throw new IllegalArgumentException("cannot use dotted field name '" + name + "' in a sub object");
                }
                flattenAssignment(path + "." + name, entry.getValue());
            }
            return;
        }
        add(path, value, true);
    }

    private static boolean isExpression(final Map<?, ?> value) {
        for (final Object key : value.keySet()) {
            if (String.valueOf(key).startsWith("$")) {
                if (value.size() != 1) {
                    throw new IllegalArgumentException(
                            "an expression specification must contain exactly one field, the name of the expression");
                }
                return true;
            }
        }
        return false;
    }

    private void add(final String path, final Object value, final boolean computed) {
        final String[] segments = requireFieldPath(path, stageName);
        Node node = root;
        for (int index = 0; index < segments.length - 1; index++) {
            final String segment = segments[index];
            if (node.projected.contains(segment) || node.expressions.containsKey(segment)) {
                throw new IllegalArgumentException("Invalid " + stageName + " :: caused by :: Path collision at " + path);
            }
            if (computed) {
                node.computedOrder.add(segment);
            }
            node = node.children.computeIfAbsent(segment, ignored -> new Node());
        }
        final String name = segments[segments.length - 1];
        if (node.projected.contains(name)
                || node.expressions.containsKey(name)
                || node.children.containsKey(name)) {
            throw new IllegalArgumentException("Invalid " + stageName + " :: caused by :: Path collision at " + path);
        }
        if (computed) {
            node.expressions.put(name, value);
            node.computedOrder.add(name);
        } else {
            node.projected.add(name);
        }
    }

    static String[] requireFieldPath(final String path, final String context) {
        if (path == null || path.isEmpty()) {
            throw new IllegalArgumentException(
                    "Invalid " + context + " :: caused by :: FieldPath cannot be constructed with empty string");
        }
        final String[] segments = path.split("\\.", -1);
        for (final String segment : segments) {
            if (segment.isEmpty()) {
                throw new IllegalArgumentException(
                        "Invalid " + context + " :: caused by :: FieldPath field names may not be empty strings.");
            }
            if (segment.startsWith("$")) {
                throw new IllegalArgumentException(
                        "Invalid " + context + " :: caused by :: FieldPath field names may not start with '$'.");
            }
        }
        return segments;
    }

    private Document applyProjections(final Node node, final Map<?, ?> source) {
        final Document output = new Document();
        for (final Map.Entry<?, ?> entry : source.entrySet()) {
            final String name = String.valueOf(entry.getKey());
            final Node child = node.children.get(name);
            if (child != null) {
                // A dropped value keeps its place: a field computed below it later lands there.
                output.put(name, projectValue(child, entry.getValue()));
            } else if (node.projected.contains(name) == (mode == Mode.INCLUDE)) {
                output.put(name, entry.getValue());
            }
        }
        return output;
    }

    private Object projectValue(final Node node, final Object value) {
        if (value instanceof Map<?, ?> map) {
            return applyProjections(node, map);
        }
        if (value instanceof List<?> list) {
            final List<Object> output = new ArrayList<>(list.size());
            for (final Object element : list) {
                output.add(projectValue(node, element));
            }
            return output;
        }
        return mode == Mode.INCLUDE ? AggregationExpressions.missing() : value;
    }

    private static Map<String, Object> applyExpressions(
            final Node node, final Document source, final Map<?, ?> current) {
        final Document output = new Document();
        for (final Map.Entry<?, ?> entry : current.entrySet()) {
            output.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        for (final String name : node.computedOrder) {
            final Node child = node.children.get(name);
            if (child != null) {
                output.put(name, computeValue(child, source, output.get(name)));
                continue;
            }
            final Object expression = node.expressions.get(name);
            output.put(
                    name,
                    expression instanceof Constant constant
                            ? constant.value()
                            : AggregationExpressions.evaluate(source, expression));
        }
        return output;
    }

    // Scalars, null and absent values give way to a new document holding the computed fields.
    private static Object computeValue(final Node node, final Document source, final Object current) {
        if (current instanceof List<?> list) {
            final List<Object> output = new ArrayList<>(list.size());
            for (final Object element : list) {
                output.add(computeValue(node, source, element));
            }
            return output;
        }
        return applyExpressions(node, source, current instanceof Map<?, ?> map ? map : Map.of());
    }

    private static Object withoutMissing(final Object value) {
        if (value instanceof Map<?, ?> map) {
            final Document output = new Document();
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (!AggregationExpressions.isMissing(entry.getValue())) {
                    output.put(String.valueOf(entry.getKey()), withoutMissing(entry.getValue()));
                }
            }
            return output;
        }
        if (value instanceof List<?> list) {
            final List<Object> output = new ArrayList<>(list.size());
            for (final Object element : list) {
                if (!AggregationExpressions.isMissing(element)) {
                    output.add(withoutMissing(element));
                }
            }
            return output;
        }
        return DocumentCopies.copyAny(value);
    }
}
