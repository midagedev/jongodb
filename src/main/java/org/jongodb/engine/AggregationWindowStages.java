package org.jongodb.engine;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;

/** {@code $setWindowFields} and {@code $fill}. */
final class AggregationWindowStages {
    private static final Set<String> RANKS = Set.of("$rank", "$denseRank", "$documentNumber");
    private static final Set<String> FILLS = Set.of("$locf", "$linearFill");
    private static final Set<String> UNSUPPORTED =
            Set.of("$derivative", "$integral", "$covariancePop", "$covarianceSamp", "$expMovingAvg");

    /**
     * A window bound. {@code "current"} in a range is the document itself, while 0 also takes in the documents with
     * the same sort value.
     */
    private record Bound(Number amount, boolean current) {
        private static final Bound CURRENT = new Bound(0, true);
    }

    /** Bounds relative to the current document; {@code null} means unbounded. */
    private record Window(boolean range, Bound lower, Bound upper, String unit) {
        private static final Window PARTITION = new Window(false, null, null, null);
    }

    private record WindowFunction(
            String field,
            String operator,
            Object argument,
            AggregationAccumulators.Accumulator accumulator,
            Window window) {}

    private AggregationWindowStages() {}

    static List<Document> setWindowFields(
            final List<Document> input, final Object rawDefinition, final CollationSupport.Config collation) {
        final Map<String, Object> definition = AggregationBucketStages.definition(
                rawDefinition, "$setWindowFields", Set.of("partitionBy", "sortBy", "output"));
        if (!(definition.get("output") instanceof Map<?, ?> output)) {
            throw new IllegalArgumentException("$setWindowFields requires an 'output' document");
        }
        final AggregationSort sort = definition.containsKey("sortBy")
                ? AggregationSort.parse(definition.get("sortBy"), "$setWindowFields.sortBy", collation)
                : null;
        final List<WindowFunction> functions = new ArrayList<>(output.size());
        for (final Map.Entry<?, ?> entry : output.entrySet()) {
            functions.add(parseFunction(String.valueOf(entry.getKey()), entry.getValue(), sort));
        }
        return apply(input, definition.get("partitionBy"), sort, functions);
    }

    /** Fills gaps with {@code $locf} or {@code $linearFill} per partition; {@code value} fields need no order. */
    static List<Document> fill(
            final List<Document> input, final Object rawDefinition, final CollationSupport.Config collation) {
        final Map<String, Object> definition = AggregationBucketStages.definition(
                rawDefinition, "$fill", Set.of("partitionBy", "partitionByFields", "sortBy", "output"));
        if (!(definition.get("output") instanceof Map<?, ?> output) || output.isEmpty()) {
            throw new IllegalArgumentException(
                    "The output field in '$fill' must contain an object with at least one element");
        }
        final Object partitionBy = fillPartition(definition);
        final AggregationSort sort = definition.containsKey("sortBy")
                ? AggregationSort.parse(definition.get("sortBy"), "$fill.sortBy", collation)
                : null;

        final List<WindowFunction> functions = new ArrayList<>();
        final Document values = new Document();
        for (final Map.Entry<?, ?> entry : output.entrySet()) {
            final String field = String.valueOf(entry.getKey());
            AggregationProjection.requireFieldPath(field, "$fill");
            final Map<String, Object> fill =
                    AggregationBucketStages.definition(entry.getValue(), "$fill.output", Set.of("method", "value"));
            if (fill.size() > 1) {
                throw new IllegalArgumentException("Each fill output specification must have exactly one of 'method'"
                        + " or 'value' fields, not both");
            }
            if (fill.containsKey("value")) {
                final List<Object> candidates = new ArrayList<>(2);
                candidates.add("$" + field);
                candidates.add(fill.get("value"));
                values.put(field, new Document("$ifNull", candidates));
            } else if (fill.containsKey("method")) {
                final Object method = fill.get("method");
                if (!"locf".equals(method) && !"linear".equals(method)) {
                    throw new IllegalArgumentException("Method must be either locf or linear");
                }
                final String operator = "locf".equals(method) ? "$locf" : "$linearFill";
                functions.add(parseFunction(field, new Document(operator, "$" + field), sort));
            }
        }

        final List<Document> filled = functions.isEmpty() ? input : apply(input, partitionBy, sort, functions);
        if (values.isEmpty()) {
            return filled;
        }
        final AggregationProjection assignments = AggregationProjection.addFields(values, "$fill");
        final List<Document> result = new ArrayList<>(filled.size());
        for (final Document document : filled) {
            result.add(assignments.apply(document));
        }
        return result;
    }

    private static Object fillPartition(final Map<String, Object> definition) {
        if (!definition.containsKey("partitionByFields")) {
            return definition.get("partitionBy");
        }
        if (definition.containsKey("partitionBy")) {
            throw new IllegalArgumentException(
                    "Maximum one of 'partitionBy' and 'partitionByFields can be specified in '$fill'");
        }
        final Document partitionBy = new Document();
        for (final String field : fieldList(definition.get("partitionByFields"), "$fill.partitionByFields")) {
            partitionBy.put(field, "$" + field);
        }
        return partitionBy;
    }

    static List<String> fieldList(final Object raw, final String context) {
        if (!(raw instanceof List<?> items)) {
            throw new IllegalArgumentException(context + " must be an array of strings");
        }
        final List<String> fields = new ArrayList<>(items.size());
        for (final Object item : items) {
            if (!(item instanceof String field)) {
                throw new IllegalArgumentException(context + " must be an array of strings");
            }
            AggregationProjection.requireFieldPath(field, context);
            fields.add(field);
        }
        return fields;
    }

    private static List<Document> apply(
            final List<Document> input,
            final Object partitionBy,
            final AggregationSort sort,
            final List<WindowFunction> functions) {
        final Map<AggregationKey, List<Document>> partitions = new LinkedHashMap<>();
        for (final Document source : input) {
            final Object partition =
                    AggregationExpressions.nullIfMissing(AggregationExpressions.evaluate(source, partitionBy));
            if (partition instanceof List<?>) {
                throw new IllegalArgumentException(
                        "An expression used to partition cannot evaluate to value of type array");
            }
            partitions.computeIfAbsent(new AggregationKey(partition), ignored -> new ArrayList<>()).add(source);
        }
        final List<AggregationKey> keys = new ArrayList<>(partitions.keySet());
        keys.sort((left, right) -> AggregationExpressions.compareValues(left.value(), right.value()));

        final List<Document> result = new ArrayList<>(input.size());
        for (final AggregationKey key : keys) {
            final List<Document> partition =
                    sort == null ? partitions.get(key) : sort.sort(partitions.get(key));
            final List<Map<String, Object>> outputs = new ArrayList<>(partition.size());
            for (int index = 0; index < partition.size(); index++) {
                outputs.add(new LinkedHashMap<>());
            }
            for (final WindowFunction function : functions) {
                final List<Object> values = evaluate(function, partition, sort);
                for (int index = 0; index < values.size(); index++) {
                    outputs.get(index).put(function.field(), values.get(index));
                }
            }
            for (int index = 0; index < partition.size(); index++) {
                result.add(functions.isEmpty()
                        ? partition.get(index)
                        : AggregationProjection.withFields(partition.get(index), outputs.get(index)));
            }
        }
        return result;
    }

    private static WindowFunction parseFunction(final String field, final Object raw, final AggregationSort sort) {
        AggregationProjection.requireFieldPath(field, "$setWindowFields");
        if (!(raw instanceof Map<?, ?> definition)) {
            throw new IllegalArgumentException("The field '" + field + "' must be a window function object");
        }
        String operator = null;
        for (final Object key : definition.keySet()) {
            if ("window".equals(key)) {
                continue;
            }
            if (operator != null || !String.valueOf(key).startsWith("$")) {
                throw new IllegalArgumentException(
                        "Window function found an unknown argument: " + key);
            }
            operator = String.valueOf(key);
        }
        if (operator == null) {
            throw new IllegalArgumentException("Expected a $-prefixed window function for field '" + field + "'");
        }
        if (UNSUPPORTED.contains(operator)) {
            throw new UnsupportedFeatureException(
                    "aggregation.setWindowFields." + operator, "unsupported window function: " + operator);
        }

        final Object argument = definition.get(operator);
        final boolean ranked = RANKS.contains(operator);
        if (ranked || FILLS.contains(operator) || "$shift".equals(operator)) {
            if (definition.containsKey("window")) {
                throw new IllegalArgumentException(operator + " does not accept a 'window' field");
            }
            if (ranked) {
                if (!(argument instanceof Map<?, ?> arguments) || !arguments.isEmpty()) {
                    throw new IllegalArgumentException(operator + " must be specified with '{}' as the value");
                }
                requireSingleSort(sort, operator);
            } else if ("$linearFill".equals(operator)) {
                requireSingleSort(sort, operator);
            } else if ("$shift".equals(operator)) {
                validateShift(argument, sort);
            }
            return new WindowFunction(field, operator, argument, null, Window.PARTITION);
        }

        final AggregationAccumulators.Accumulator accumulator = "$mergeObjects".equals(operator)
                ? null
                : AggregationAccumulators.parse(field, operator, argument);
        if (accumulator == null) {
            throw new IllegalArgumentException("Unrecognized window function, " + operator);
        }
        return new WindowFunction(
                field, operator, argument, accumulator, parseWindow(definition.get("window"),
                        definition.containsKey("window"), sort));
    }

    private static void requireSingleSort(final AggregationSort sort, final String operator) {
        if (sort == null || sort.keys().size() != 1) {
            throw new IllegalArgumentException(operator
                    + " must be specified with a top level sortBy expression with exactly one element");
        }
    }

    private static void validateShift(final Object argument, final AggregationSort sort) {
        final Map<String, Object> definition =
                AggregationBucketStages.definition(argument, "$shift", Set.of("output", "by", "default"));
        if (sort == null) {
            throw new IllegalArgumentException("'$shift' requires a sortBy");
        }
        if (!definition.containsKey("output") || !definition.containsKey("by")) {
            throw new IllegalArgumentException("$shift requires 'output' and 'by'");
        }
        requireInteger(definition.get("by"), "'$shift:by' field must be an integer");
        if (AggregationPipeline.containsFieldReference(definition.get("default"))) {
            throw new IllegalArgumentException("'$shift:default' expression must yield a constant value.");
        }
    }

    private static int requireInteger(final Object value, final String message) {
        if (!(value instanceof Number number)
                || Math.rint(number.doubleValue()) != number.doubleValue()
                || Math.abs(number.doubleValue()) > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(message);
        }
        return number.intValue();
    }

    private static Window parseWindow(final Object raw, final boolean present, final AggregationSort sort) {
        if (!present) {
            return Window.PARTITION;
        }
        final Map<String, Object> definition =
                AggregationBucketStages.definition(raw, "'window'", Set.of("documents", "range", "unit"));
        if (definition.isEmpty()) {
            return Window.PARTITION;
        }
        if (definition.containsKey("documents") == definition.containsKey("range")) {
            throw new IllegalArgumentException("'window' field must specify one of 'documents' or 'range'");
        }
        if (definition.containsKey("documents")) {
            if (definition.containsKey("unit")) {
                throw new IllegalArgumentException("'window' field that specifies 'unit' must also specify 'range'");
            }
            final List<Bound> bounds = parseBounds(definition.get("documents"), "documents", true);
            if (sort == null && (bounds.get(0) != null || bounds.get(1) != null)) {
                throw new IllegalArgumentException("Document-based bounds require a sortBy");
            }
            return new Window(false, bounds.get(0), bounds.get(1), null);
        }
        final String unit = definition.containsKey("unit")
                ? AggregationDateExpressions.requireUnit(definition.get("unit"), "window")
                : null;
        final List<Bound> bounds = parseBounds(definition.get("range"), "range", unit != null);
        if (sort == null || sort.keys().size() != 1 || sort.keys().get(0).direction() != 1) {
            throw new IllegalArgumentException("Range-based bounds require sortBy a single ascending field");
        }
        return new Window(true, bounds.get(0), bounds.get(1), unit);
    }

    private static List<Bound> parseBounds(final Object raw, final String kind, final boolean integral) {
        if (!(raw instanceof List<?> bounds) || bounds.size() != 2) {
            throw new IllegalArgumentException("Window bounds must be a 2-element array: " + kind);
        }
        final List<Bound> parsed = new ArrayList<>(2);
        for (final Object bound : bounds) {
            if ("unbounded".equals(bound)) {
                parsed.add(null);
            } else if ("current".equals(bound)) {
                parsed.add(Bound.CURRENT);
            } else if (!(bound instanceof Number number)) {
                throw new IllegalArgumentException(
                        "Window bounds must be 'unbounded', 'current', or a number: " + kind);
            } else if (integral) {
                parsed.add(new Bound(
                        requireInteger(number, "Numeric " + kind + "-based bounds must be an integer"), false));
            } else {
                parsed.add(new Bound(number, false));
            }
        }
        if (parsed.get(0) != null
                && parsed.get(1) != null
                && BsonNumbers.compare(parsed.get(0).amount(), parsed.get(1).amount()) > 0) {
            throw new IllegalArgumentException("Lower bound must not exceed upper bound: " + raw);
        }
        return parsed;
    }

    private static List<Object> evaluate(
            final WindowFunction function, final List<Document> partition, final AggregationSort sort) {
        if (function.accumulator() != null) {
            return evaluateAccumulator(function, partition, sort);
        }
        return switch (function.operator()) {
            case "$shift" -> shift(partition, (Map<?, ?>) function.argument());
            case "$locf" -> lastObservation(partition, function.argument());
            case "$linearFill" -> linearFill(partition, function.argument(), sort);
            default -> ranks(partition, function.operator(), sort);
        };
    }

    private static List<Object> ranks(
            final List<Document> partition, final String operator, final AggregationSort sort) {
        final List<Object> values = new ArrayList<>(partition.size());
        Object previous = null;
        int rank = 0;
        for (int index = 0; index < partition.size(); index++) {
            final Object current =
                    AggregationExpressions.resolvePath(partition.get(index), sort.keys().get(0).path());
            final boolean advanced = index == 0 || !AggregationExpressions.valuesEqual(previous, current);
            rank = switch (operator) {
                case "$documentNumber" -> index + 1;
                case "$denseRank" -> advanced ? rank + 1 : rank;
                default -> advanced ? index + 1 : rank;
            };
            values.add(rank);
            previous = current;
        }
        return values;
    }

    private static List<Object> shift(final List<Document> partition, final Map<?, ?> definition) {
        final long by = ((Number) definition.get("by")).longValue();
        final Object fallback = valueOrNull(new Document(), definition.get("default"));
        final List<Object> values = new ArrayList<>(partition.size());
        for (int index = 0; index < partition.size(); index++) {
            final long target = index + by;
            final Object shifted = target >= 0 && target < partition.size()
                    ? AggregationExpressions.evaluate(partition.get((int) target), definition.get("output"))
                    : AggregationExpressions.missing();
            values.add(AggregationExpressions.isMissing(shifted) ? DocumentCopies.copyAny(fallback) : shifted);
        }
        return values;
    }

    private static List<Object> lastObservation(final List<Document> partition, final Object expression) {
        final List<Object> values = new ArrayList<>(partition.size());
        Object last = null;
        for (final Document document : partition) {
            final Object value = valueOrNull(document, expression);
            if (value != null) {
                last = value;
            }
            values.add(DocumentCopies.copyAny(last));
        }
        return values;
    }

    private static List<Object> linearFill(
            final List<Document> partition, final Object expression, final AggregationSort sort) {
        final List<Object> values = new ArrayList<>(partition.size());
        final List<Number> positions = new ArrayList<>(partition.size());
        for (final Document document : partition) {
            final Object value = valueOrNull(document, expression);
            if (value != null && !(value instanceof Number)) {
                throw new IllegalArgumentException("Value to be filled must be numeric or nullish, but found "
                        + AggregationExpressions.typeName(value));
            }
            values.add(value);
            final Number position = linearPosition(
                    AggregationExpressions.resolvePath(document, sort.keys().get(0).path()));
            if (!positions.isEmpty()
                    && BsonNumbers.compare(positions.get(positions.size() - 1), position) == 0) {
                throw new IllegalArgumentException("There can be no repeated values in the sort field");
            }
            positions.add(position);
        }
        int left = -1;
        for (int right = 0; right < values.size(); right++) {
            if (values.get(right) == null) {
                continue;
            }
            for (int gap = left + 1; left >= 0 && gap < right; gap++) {
                final Number start = (Number) values.get(left);
                final Number slope = BsonNumbers.divide(
                        BsonNumbers.subtract((Number) values.get(right), start),
                        BsonNumbers.subtract(positions.get(right), positions.get(left)));
                values.set(gap, BsonNumbers.add(
                        start,
                        BsonNumbers.multiply(
                                BsonNumbers.subtract(positions.get(gap), positions.get(left)), slope)));
            }
            left = right;
        }
        return values;
    }

    private static Number linearPosition(final Object value) {
        if (value instanceof Number number) {
            return number;
        }
        if (!AggregationExpressions.isDate(value)) {
            throw new IllegalArgumentException("Value of the sortBy field must be numeric or a date, but found "
                    + AggregationExpressions.typeName(value));
        }
        return AggregationExpressions.coerceInstant(value).toEpochMilli();
    }

    private static List<Object> evaluateAccumulator(
            final WindowFunction function, final List<Document> partition, final AggregationSort sort) {
        final Window window = function.window();
        final List<Object> positions = window.range() ? rangePositions(partition, window, sort) : null;
        final AggregationAccumulators.Accumulator accumulator = function.accumulator();
        final boolean additive = "$sum".equals(function.operator()) || "$avg".equals(function.operator());
        final List<Object> values = new ArrayList<>(partition.size());
        // Totals of windows that only grow are carried along instead of being summed again for every document.
        BsonNumbers.Total running = null;
        Object value = null;
        int start = 0;
        int end = 0;
        int previousStart = -1;
        int previousEnd = -1;
        for (int index = 0; index < partition.size(); index++) {
            if (window.range()) {
                if (window.lower() != null && window.lower().current()) {
                    start = index;
                } else if (window.lower() != null) {
                    final Object bound = offset(positions.get(index), window.lower().amount(), window.unit());
                    while (start < partition.size()
                            && MongoValueComparator.compare(positions.get(start), bound) < 0) {
                        start++;
                    }
                }
                if (window.upper() != null && window.upper().current()) {
                    end = index + 1;
                } else if (window.upper() != null) {
                    final Object bound = offset(positions.get(index), window.upper().amount(), window.unit());
                    while (end < partition.size()
                            && MongoValueComparator.compare(positions.get(end), bound) <= 0) {
                        end++;
                    }
                } else {
                    end = partition.size();
                }
            } else {
                start = window.lower() == null ? 0 : clamp((long) index + window.lower().amount().intValue(), partition.size());
                end = window.upper() == null
                        ? partition.size()
                        : clamp((long) index + window.upper().amount().intValue() + 1, partition.size());
            }
            if (start != previousStart || end != previousEnd) {
                if (additive && start == 0) {
                    if (running == null) {
                        running = new BsonNumbers.Total();
                        previousEnd = 0;
                    }
                    for (final Number number : AggregationAccumulators.numbers(
                            partition.subList(Math.max(previousEnd, 0), Math.max(end, 0)), function.argument())) {
                        running.add(number);
                    }
                    value = "$sum".equals(function.operator()) ? running.value() : running.mean();
                } else {
                    value = AggregationAccumulators.evaluate(
                            accumulator, partition.subList(start, Math.max(start, end)), null);
                    if (window.lower() != null
                            && "$stdDevPop".equals(function.operator())
                            && Double.valueOf(0d).equals(value)
                            && AggregationAccumulators.numbers(
                                    partition.subList(start, end), function.argument()).size() == 1) {
                        // The server computes sliding windows incrementally and reports an int for one value.
                        value = 0;
                    }
                }
                previousStart = start;
                previousEnd = end;
            }
            values.add(DocumentCopies.copyAny(value));
        }
        return values;
    }

    private static int clamp(final long position, final int size) {
        return (int) Math.max(0L, Math.min(position, size));
    }

    private static List<Object> rangePositions(
            final List<Document> partition, final Window window, final AggregationSort sort) {
        final List<Object> positions = new ArrayList<>(partition.size());
        for (final Document document : partition) {
            final Object position = AggregationExpressions.resolvePath(document, sort.keys().get(0).path());
            if (window.unit() == null ? !(position instanceof Number) : !AggregationExpressions.isDate(position)) {
                throw new IllegalArgumentException(window.unit() == null
                        ? "Invalid range: Expected the sortBy field to be a number, but it was "
                                + AggregationExpressions.typeName(position)
                        : "Invalid range: Expected the sortBy field to be a Date, but it was "
                                + AggregationExpressions.typeName(position));
            }
            positions.add(position);
        }
        return positions;
    }

    static Object offset(final Object position, final Number amount, final String unit) {
        if (unit == null) {
            return BsonNumbers.add((Number) position, amount);
        }
        final Instant moved = AggregationDateExpressions.addUnits(
                AggregationExpressions.coerceInstant(position), unit, amount.longValue(), ZoneOffset.UTC);
        return Date.from(moved);
    }

    private static Object valueOrNull(final Document source, final Object expression) {
        return AggregationExpressions.nullIfMissing(AggregationExpressions.evaluate(source, expression));
    }
}
