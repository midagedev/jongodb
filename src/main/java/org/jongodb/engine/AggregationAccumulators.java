package org.jongodb.engine;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;

/** Accumulators of {@code $group}, {@code $bucket}, {@code $bucketAuto} and {@code $setWindowFields}. */
final class AggregationAccumulators {
    private static final Set<String> UNARY = Set.of(
            "$sum", "$avg", "$min", "$max", "$first", "$last", "$push", "$addToSet", "$mergeObjects",
            "$stdDevPop", "$stdDevSamp");
    private static final Set<String> WITH_N =
            Set.of("$firstN", "$lastN", "$minN", "$maxN", "$topN", "$bottomN");
    private static final Set<String> SORTED = Set.of("$top", "$bottom", "$topN", "$bottomN");

    record Accumulator(String outputField, String operator, Object argument, AggregationSort sort) {}

    private AggregationAccumulators() {}

    /** Parses the accumulator fields of a group specification, skipping {@code _id}. */
    static List<Accumulator> parseAll(final Map<String, Object> definitions) {
        final List<Accumulator> accumulators = new ArrayList<>(definitions.size());
        for (final Map.Entry<String, Object> entry : definitions.entrySet()) {
            if ("_id".equals(entry.getKey())) {
                continue;
            }
            final String field = entry.getKey();
            if (field.indexOf('.') >= 0) {
                throw new IllegalArgumentException("The field name '" + field + "' cannot contain '.'");
            }
            if (field.startsWith("$")) {
                throw new IllegalArgumentException("The field name '" + field + "' cannot be an operator name");
            }
            if (!(entry.getValue() instanceof Map<?, ?> definition)) {
                throw new IllegalArgumentException("The field '" + field + "' must be an accumulator object");
            }
            if (definition.size() != 1) {
                throw new IllegalArgumentException("The field '" + field + "' must specify one accumulator");
            }
            final Map.Entry<?, ?> only = definition.entrySet().iterator().next();
            final String operator = String.valueOf(only.getKey());
            final Accumulator accumulator = parse(field, operator, only.getValue());
            if (accumulator == null) {
                throw new UnsupportedFeatureException(
                        "aggregation.group.accumulator." + operator, "unsupported $group accumulator: " + operator);
            }
            accumulators.add(accumulator);
        }
        return List.copyOf(accumulators);
    }

    /** Returns {@code null} when the operator is not an accumulator. */
    static Accumulator parse(final String field, final String operator, final Object argument) {
        if (UNARY.contains(operator)) {
            if (argument instanceof List<?>) {
                throw new IllegalArgumentException("The " + operator + " accumulator is a unary operator");
            }
            return new Accumulator(field, operator, argument, null);
        }
        if ("$count".equals(operator)) {
            if (!(argument instanceof Map<?, ?> arguments) || !arguments.isEmpty()) {
                throw new IllegalArgumentException("$count takes no arguments, i.e. $count:{}");
            }
            return new Accumulator(field, operator, argument, null);
        }
        if ("$median".equals(operator) || "$percentile".equals(operator)) {
            validatePercentile(operator, argument);
            return new Accumulator(field, operator, argument, null);
        }
        if (!WITH_N.contains(operator) && !SORTED.contains(operator)) {
            return null;
        }
        final Set<String> required = !SORTED.contains(operator)
                ? Set.of("input", "n")
                : WITH_N.contains(operator) ? Set.of("output", "sortBy", "n") : Set.of("output", "sortBy");
        if (!(argument instanceof Map<?, ?> definition)) {
            throw new IllegalArgumentException("specification must be an object; found " + operator);
        }
        if (!definition.keySet().equals(required)) {
            throw new IllegalArgumentException(operator + " requires exactly " + required);
        }
        return new Accumulator(
                field,
                operator,
                argument,
                SORTED.contains(operator)
                        ? AggregationSort.parse(
                                definition.get("sortBy"), operator + ".sortBy", AggregationExpressions.collation())
                        : null);
    }

    /**
     * Evaluates one accumulator over the documents of a group. {@code groupId} is the document an {@code n}
     * expression may refer to; it is empty unless the group key is a document.
     */
    static Object evaluate(final Accumulator accumulator, final List<Document> sources, final Object groupId) {
        final Object argument = accumulator.argument();
        final String operator = accumulator.operator();
        return switch (operator) {
            case "$sum" -> total(sources, argument).value();
            case "$avg" -> total(sources, argument).mean();
            case "$min" -> minMax(sources, argument, false);
            case "$max" -> minMax(sources, argument, true);
            case "$first" -> sources.isEmpty() ? null : valueOrNull(sources.get(0), argument);
            case "$last" -> sources.isEmpty() ? null : valueOrNull(sources.get(sources.size() - 1), argument);
            case "$push" -> push(sources, argument);
            case "$addToSet" -> addToSet(sources, argument);
            case "$mergeObjects" -> mergeObjects(sources, argument);
            case "$count" -> sources.size();
            case "$stdDevPop", "$stdDevSamp" ->
                    AggregationArrayExpressions.standardDeviation(
                            numbers(sources, argument), "$stdDevSamp".equals(operator));
            case "$median", "$percentile" -> percentile(sources, (Map<?, ?>) argument);
            case "$top" -> single(selectSorted(accumulator, sources, 1, false));
            case "$bottom" -> single(selectSorted(accumulator, sources, 1, true));
            default -> {
                final Map<?, ?> definition = (Map<?, ?>) argument;
                final int n = evaluateN(definition.get("n"), groupId, operator);
                yield switch (operator) {
                    case "$firstN", "$lastN" ->
                            positional(sources, definition.get("input"), n, "$lastN".equals(operator));
                    case "$minN", "$maxN" -> minMaxN(sources, definition.get("input"), n, "$maxN".equals(operator));
                    default -> selectSorted(accumulator, sources, n, "$bottomN".equals(operator));
                };
            }
        };
    }

    private static Object valueOrNull(final Document source, final Object expression) {
        return AggregationExpressions.nullIfMissing(AggregationExpressions.evaluate(source, expression));
    }

    static List<Number> numbers(final List<Document> sources, final Object expression) {
        final List<Number> numbers = new ArrayList<>(sources.size());
        for (final Document source : sources) {
            if (AggregationExpressions.evaluate(source, expression) instanceof Number number) {
                numbers.add(number);
            }
        }
        return numbers;
    }

    private static BsonNumbers.Total total(final List<Document> sources, final Object expression) {
        final BsonNumbers.Total total = new BsonNumbers.Total();
        for (final Document source : sources) {
            if (AggregationExpressions.evaluate(source, expression) instanceof Number number) {
                total.add(number);
            }
        }
        return total;
    }

    private static Object minMax(final List<Document> sources, final Object expression, final boolean maximum) {
        Object selected = null;
        for (final Document source : sources) {
            final Object value = valueOrNull(source, expression);
            if (value == null) {
                continue;
            }
            final int compared = selected == null ? 0 : AggregationExpressions.compareValues(value, selected);
            if (selected == null || (maximum ? compared > 0 : compared < 0)) {
                selected = value;
            }
        }
        return selected;
    }

    private static List<Object> push(final List<Document> sources, final Object expression) {
        final List<Object> output = new ArrayList<>(sources.size());
        for (final Document source : sources) {
            final Object value = AggregationExpressions.evaluate(source, expression);
            if (!AggregationExpressions.isMissing(value)) {
                output.add(value);
            }
        }
        return output;
    }

    private static List<Object> addToSet(final List<Document> sources, final Object expression) {
        final Set<AggregationKey> seen = new java.util.HashSet<>();
        final List<Object> output = new ArrayList<>();
        for (final Object value : push(sources, expression)) {
            if (seen.add(new AggregationKey(value))) {
                output.add(value);
            }
        }
        return output;
    }

    private static Document mergeObjects(final List<Document> sources, final Object expression) {
        final Document merged = new Document();
        for (final Document source : sources) {
            final Object value = valueOrNull(source, expression);
            if (value == null) {
                continue;
            }
            if (!(value instanceof Map<?, ?> map)) {
                throw new IllegalArgumentException("$mergeObjects requires object inputs, but input is of type "
                        + AggregationExpressions.typeName(value));
            }
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                merged.put(String.valueOf(entry.getKey()), entry.getValue());
            }
        }
        return merged;
    }

    private static List<Object> positional(
            final List<Document> sources, final Object expression, final int n, final boolean fromEnd) {
        final int start = fromEnd ? Math.max(0, sources.size() - n) : 0;
        final int end = fromEnd ? sources.size() : Math.min(sources.size(), n);
        final List<Object> output = new ArrayList<>(end - start);
        for (final Document source : sources.subList(start, end)) {
            output.add(valueOrNull(source, expression));
        }
        return output;
    }

    private static List<Object> minMaxN(
            final List<Document> sources, final Object expression, final int n, final boolean maximum) {
        final List<Object> values = new ArrayList<>(sources.size());
        for (final Document source : sources) {
            final Object value = valueOrNull(source, expression);
            if (value != null) {
                values.add(value);
            }
        }
        values.sort(AggregationExpressions::compareValues);
        if (maximum) {
            // Values that compare equal come out last-seen first, as they do on the server.
            java.util.Collections.reverse(values);
        }
        return new ArrayList<>(values.subList(0, Math.min(n, values.size())));
    }

    private static List<Object> selectSorted(
            final Accumulator accumulator, final List<Document> sources, final int n, final boolean bottom) {
        return positional(
                accumulator.sort().sort(sources), ((Map<?, ?>) accumulator.argument()).get("output"), n, bottom);
    }

    private static Object single(final List<Object> values) {
        return values.isEmpty() ? null : values.get(0);
    }

    private static int evaluateN(final Object expression, final Object groupId, final String operator) {
        final Document context = new Document();
        if (groupId instanceof Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                context.put(String.valueOf(entry.getKey()), entry.getValue());
            }
        }
        final Object value = valueOrNull(context, expression);
        if (!(value instanceof Number number)
                || !BsonNumbers.isFinite(number)
                || Math.rint(number.doubleValue()) != number.doubleValue()
                || number.doubleValue() < 1d) {
            throw new IllegalArgumentException(operator + ".n must evaluate to a positive integer");
        }
        return (int) Math.min(number.doubleValue(), Integer.MAX_VALUE);
    }

    private static void validatePercentile(final String operator, final Object argument) {
        final boolean median = "$median".equals(operator);
        final Set<String> fields = median ? Set.of("input", "method") : Set.of("input", "p", "method");
        if (!(argument instanceof Map<?, ?> definition) || !definition.keySet().equals(fields)) {
            throw new IllegalArgumentException(
                    median ? "$median requires input and method" : "$percentile requires input, p, and method");
        }
        if (!"approximate".equals(definition.get("method"))) {
            throw new IllegalArgumentException("percentile method must be 'approximate'");
        }
    }

    // Like the server's digest on inputs of this size, the result is always one of the input values.
    private static Object percentile(final List<Document> sources, final Map<?, ?> definition) {
        final List<Double> samples = new ArrayList<>();
        for (final Number number : numbers(sources, definition.get("input"))) {
            if (!BsonNumbers.isNaN(number)) {
                samples.add(BsonNumbers.toDouble(number));
            }
        }
        samples.sort(Double::compare);
        if (!definition.containsKey("p")) {
            return discretePercentile(samples, 0.5d);
        }
        if (!(AggregationExpressions.evaluate(new Document(), definition.get("p")) instanceof List<?> percentiles)
                || percentiles.isEmpty()) {
            throw new IllegalArgumentException("$percentile.p must be a non-empty array");
        }
        final List<Object> output = new ArrayList<>(percentiles.size());
        for (final Object percentile : percentiles) {
            if (!(percentile instanceof Number number)
                    || !(number.doubleValue() >= 0d)
                    || number.doubleValue() > 1d) {
                throw new IllegalArgumentException("$percentile.p entries must be numbers in [0, 1]");
            }
            output.add(discretePercentile(samples, number.doubleValue()));
        }
        return output;
    }

    private static Object discretePercentile(final List<Double> sorted, final double percentile) {
        if (sorted.isEmpty()) {
            return null;
        }
        return sorted.get(Math.max(0, (int) Math.ceil(percentile * sorted.size()) - 1));
    }
}
