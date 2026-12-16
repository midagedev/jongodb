package org.jongodb.engine;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.bson.BsonRegularExpression;
import org.bson.Document;

/**
 * Finds the array index that {@code $} in an update path stands for.
 *
 * <p>The server orders the predicates of a query by operator type, then path, and each predicate that matches through
 * an array overwrites the index, so the last one in that order decides. Predicates inside negations and inside
 * {@code $or} with several branches never set it.
 */
final class PositionalMatch {
    private static final List<String> OPERATOR_ORDER = List.of(
            "$elemMatch:object", "$elemMatch:value", "$size", "$eq", "$lte", "$lt", "$gt", "$gte", "$regex", "$mod",
            "$exists", "$in", "$bitsAllSet", "$bitsAllClear", "$bitsAnySet", "$bitsAnyClear", "$type");
    private static final Set<String> LIST_COMPARISONS = Set.of("$lte", "$lt", "$gt", "$gte");
    private static final Object MISSING = new Object();

    private PositionalMatch() {}

    /** The index as a field name, or {@code null} when no predicate matched through an array. */
    static String find(final Document document, final Document query, final CollationSupport.Config collation) {
        final List<Leaf> leaves = new ArrayList<>();
        collect(query, leaves);
        leaves.sort(Comparator.<Leaf>comparingInt(leaf -> OPERATOR_ORDER.indexOf(leaf.order()))
                .thenComparing(Leaf::path));
        for (int i = leaves.size() - 1; i >= 0; i--) {
            final Leaf leaf = leaves.get(i);
            final Match match = leaf.find(document, leaf.path().split("\\."), 0, collation);
            if (match != null && match.index() != null) {
                return match.index();
            }
        }
        return null;
    }

    private static void collect(final Map<?, ?> query, final List<Leaf> leaves) {
        for (final Map.Entry<?, ?> entry : query.entrySet()) {
            final String key = (String) entry.getKey();
            if ("$and".equals(key)) {
                for (final Object clause : (List<?>) entry.getValue()) {
                    collect((Map<?, ?>) clause, leaves);
                }
            } else if ("$or".equals(key)) {
                collectOr((List<?>) entry.getValue(), leaves);
            } else if (!key.startsWith("$")) {
                collectField(key, entry.getValue(), leaves);
            }
        }
    }

    // The server simplifies a $or with one branch to that branch, and equalities on one path to $in.
    private static void collectOr(final List<?> clauses, final List<Leaf> leaves) {
        if (clauses.size() == 1) {
            collect((Map<?, ?>) clauses.get(0), leaves);
            return;
        }
        final List<Object> values = new ArrayList<>(clauses.size());
        String path = null;
        for (final Object clause : clauses) {
            final List<Leaf> branch = new ArrayList<>(1);
            collect((Map<?, ?>) clause, branch);
            if (((Map<?, ?>) clause).size() != 1
                    || branch.size() != 1
                    || !Set.of("$eq", "$regex").contains(branch.get(0).operator())
                    || (path != null && !path.equals(branch.get(0).path()))) {
                return;
            }
            path = branch.get(0).path();
            values.add(branch.get(0).operand());
        }
        leaves.add(new Leaf("$in", "$in", path, values));
    }

    private static void collectField(final String path, final Object condition, final List<Leaf> leaves) {
        if (isRegex(condition)) {
            leaves.add(new Leaf("$regex", "$regex", path, condition));
            return;
        }
        if (!(condition instanceof Map<?, ?> operators) || !isOperatorDocument(operators)) {
            leaves.add(new Leaf("$eq", "$eq", path, condition));
            return;
        }
        for (final Map.Entry<?, ?> entry : operators.entrySet()) {
            final String operator = (String) entry.getKey();
            final Object operand = entry.getValue();
            switch (operator) {
                case "$all" -> {
                    for (final Object value : (List<?>) operand) {
                        collectField(path, value instanceof Map<?, ?> map && map.containsKey("$elemMatch")
                                ? value
                                : isRegex(value) ? value : new Document("$eq", value), leaves);
                    }
                }
                case "$in" -> {
                    final List<?> values = (List<?>) operand;
                    if (values.size() == 1) {
                        final Object value = values.get(0);
                        collectField(path, isRegex(value) ? value : new Document("$eq", value), leaves);
                    } else {
                        leaves.add(new Leaf(operator, operator, path, operand));
                    }
                }
                case "$elemMatch" -> leaves.add(new Leaf(
                        operator,
                        isValueMatch(operand) ? "$elemMatch:value" : "$elemMatch:object",
                        path,
                        operand));
                case "$regex" -> leaves.add(new Leaf(
                        operator,
                        operator,
                        path,
                        operators.containsKey("$options")
                                ? new Document("$regex", operand).append("$options", operators.get("$options"))
                                : new Document("$regex", operand)));
                case "$exists" -> {
                    if (Boolean.TRUE.equals(operand)) {
                        leaves.add(new Leaf(operator, operator, path, operand));
                    }
                }
                default -> {
                    if (OPERATOR_ORDER.contains(operator)) {
                        leaves.add(new Leaf(operator, operator, path, operand));
                    }
                }
            }
        }
    }

    private static boolean isValueMatch(final Object criteria) {
        if (!(criteria instanceof Map<?, ?> map) || map.isEmpty()) {
            return false;
        }
        final String first = (String) map.keySet().iterator().next();
        return first.startsWith("$") && !Set.of("$and", "$or", "$nor", "$expr").contains(first);
    }

    private static boolean isOperatorDocument(final Map<?, ?> map) {
        return !map.isEmpty() && ((String) map.keySet().iterator().next()).startsWith("$");
    }

    private static boolean isRegex(final Object value) {
        return value instanceof BsonRegularExpression || value instanceof Pattern;
    }

    private record Match(String index) {}

    /** One predicate; {@code order} is its position key in {@link #OPERATOR_ORDER}. */
    private record Leaf(String operator, String order, String path, Object operand) {
        /** The first match below {@code value}, or {@code null}; its index is null outside implicit array traversal. */
        Match find(
                final Object value,
                final String[] segments,
                final int position,
                final CollationSupport.Config collation) {
            if (position == segments.length) {
                return findAtEnd(value, collation);
            }
            if (value instanceof Map<?, ?> map) {
                final String name = segments[position];
                return find(map.containsKey(name) ? map.get(name) : MISSING, segments, position + 1, collation);
            }
            if (!(value instanceof List<?> list)) {
                return matches(MISSING, collation) ? new Match(null) : null;
            }
            final int wanted = UpdateTree.arrayIndex(segments[position]);
            for (int i = 0; i < list.size(); i++) {
                final Object element = list.get(i);
                if (element instanceof Map<?, ?> && find(element, segments, position, collation) != null) {
                    return new Match(Integer.toString(i));
                }
                if (i != wanted) {
                    continue;
                }
                final Match match;
                if (position < segments.length - 1) {
                    if (!(element instanceof Map<?, ?> || element instanceof List<?>)) {
                        continue;
                    }
                    match = find(element, segments, position + 1, collation);
                } else if (isArrayPredicate()) {
                    match = findAtEnd(element, collation);
                } else {
                    match = single(element, collation);
                }
                if (match != null) {
                    return match;
                }
            }
            return null;
        }

        private Match findAtEnd(final Object value, final CollationSupport.Config collation) {
            if (!(value instanceof List<?> list)) {
                return isArrayPredicate() ? null : single(value, collation);
            }
            if ("$size".equals(operator)) {
                return single(list, collation);
            }
            for (int i = 0; i < list.size(); i++) {
                if (matches(list.get(i), collation)) {
                    return new Match(Integer.toString(i));
                }
            }
            return "$elemMatch".equals(operator) ? null : single(list, collation);
        }

        private Match single(final Object value, final CollationSupport.Config collation) {
            return matches(value, collation) ? new Match(null) : null;
        }

        private boolean isArrayPredicate() {
            return "$elemMatch".equals(operator) || "$size".equals(operator);
        }

        /** Whether the value itself, without looking into it, satisfies the predicate. */
        private boolean matches(final Object value, final CollationSupport.Config collation) {
            if (value == MISSING) {
                return Set.of("$eq", "$in").contains(operator) && test(new Document(), collation);
            }
            if ("$elemMatch".equals(operator)) {
                return test(new Document("v", Collections.singletonList(value)), collation);
            }
            if (!(value instanceof List<?>) || "$size".equals(operator)) {
                return test(new Document("v", value), collation);
            }
            return switch (operator) {
                case "$exists" -> true;
                case "$type" -> "array".equals(operand)
                        || (operand instanceof Number code && code.intValue() == 4);
                case "$eq" -> MongoValueComparator.compare(value, operand, collation) == 0;
                case "$in" -> ((List<?>) operand)
                        .stream().anyMatch(item -> MongoValueComparator.compare(value, item, collation) == 0);
                default -> LIST_COMPARISONS.contains(operator) && operand instanceof List<?> && compares(value, collation);
            };
        }

        private boolean compares(final Object value, final CollationSupport.Config collation) {
            final int order = MongoValueComparator.compare(value, operand, collation);
            return switch (operator) {
                case "$lt" -> order < 0;
                case "$lte" -> order <= 0;
                case "$gt" -> order > 0;
                default -> order >= 0;
            };
        }

        private boolean test(final Document wrapped, final CollationSupport.Config collation) {
            final Object condition = "$regex".equals(operator) ? operand : new Document(operator, operand);
            return QueryMatcher.matches(wrapped, new Document("v", condition), collation);
        }
    }
}
