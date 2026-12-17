package org.jongodb.engine;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;

/** {@code $densify}: adds documents for the missing steps of a numeric or date field. */
final class AggregationDensify {
    private static final int MAX_GENERATED = 500_000;

    private static final class Series {
        private final Document template;
        /** Next step to write; {@code null} until a document reaches the range. */
        private Object next;

        private Series(final Document template) {
            this.template = template;
        }
    }

    private final String field;
    private final List<String> partitionFields;
    private final Number step;
    private final String unit;
    private final List<Document> output = new ArrayList<>();
    private int generated;

    private AggregationDensify(
            final String field, final List<String> partitionFields, final Number step, final String unit) {
        this.field = field;
        this.partitionFields = partitionFields;
        this.step = step;
        this.unit = unit;
    }

    static List<Document> apply(
            final List<Document> input, final Object rawDefinition, final CollationSupport.Config collation) {
        final Map<String, Object> definition = AggregationBucketStages.definition(
                rawDefinition, "$densify", Set.of("field", "partitionByFields", "range"));
        if (!(definition.get("field") instanceof String field)) {
            throw new IllegalArgumentException("$densify.field must be a string");
        }
        AggregationProjection.requireFieldPath(field, "$densify");
        final List<String> partitionFields = definition.containsKey("partitionByFields")
                ? AggregationWindowStages.fieldList(
                        definition.get("partitionByFields"), "$densify.partitionByFields")
                : List.of();
        if (partitionFields.contains(field)) {
            throw new IllegalArgumentException("partitionByFields cannot include field that is being densified");
        }
        final Map<String, Object> range = AggregationBucketStages.definition(
                definition.get("range"), "$densify.range", Set.of("step", "unit", "bounds"));
        if (!(range.get("step") instanceof Number step) || !(step.doubleValue() > 0d)) {
            throw new IllegalArgumentException(
                    "The step parameter in a range statement must be a strictly positive numeric value");
        }
        final String unit = range.containsKey("unit")
                ? AggregationDateExpressions.requireUnit(range.get("unit"), "$densify")
                : null;
        if (unit != null && Math.rint(step.doubleValue()) != step.doubleValue()) {
            throw new IllegalArgumentException("The step parameter in a range statement must be a whole number when"
                    + " densifying a date range");
        }

        final AggregationDensify densify = new AggregationDensify(field, partitionFields, step, unit);
        final Object bounds = range.get("bounds");
        if ("full".equals(bounds)) {
            final List<Document> sorted =
                    AggregationSort.parse(new Document(field, 1), "$densify", collation).sort(input);
            return densify.densify(sorted, true, null, null);
        }
        if ("partition".equals(bounds)) {
            if (partitionFields.isEmpty()) {
                throw new IllegalArgumentException("One cannot specify the bounds as 'partition' without specifying a"
                        + " non-empty array of partitionByFields. You may have meant to specify 'full' bounds.");
            }
            return densify.densify(densify.sortByPartition(input, collation), false, null, null);
        }
        if (!(bounds instanceof List<?> pair)) {
            throw new IllegalArgumentException("Bounds must be 'full', 'partition', or an array of two values");
        }
        if (pair.size() != 2) {
            throw new IllegalArgumentException("A bounding array in a range statement must have exactly two elements");
        }
        final Object lower = pair.get(0);
        final Object upper = pair.get(1);
        densify.validateBounds(lower, upper);
        return densify.densify(densify.sortByPartition(input, collation), false, lower, upper);
    }

    private List<Document> sortByPartition(final List<Document> input, final CollationSupport.Config collation) {
        final Document order = new Document();
        partitionFields.forEach(name -> order.put(name, 1));
        order.put(field, 1);
        return AggregationSort.parse(order, "$densify", collation).sort(input);
    }

    private void validateBounds(final Object lower, final Object upper) {
        final boolean numeric = lower instanceof Number && upper instanceof Number;
        final boolean dates = AggregationExpressions.isDate(lower) && AggregationExpressions.isDate(upper);
        if ((!numeric && !dates) || MongoValueComparator.compare(lower, upper) > 0) {
            throw new IllegalArgumentException(
                    "A bounding array must be an ascending array of either two dates or two numbers");
        }
        if (numeric && unit != null) {
            throw new IllegalArgumentException("Numeric bounds may not have unit parameter");
        }
        if (dates && unit == null) {
            throw new IllegalArgumentException("Date bounds must have a unit parameter");
        }
        if (numeric && !(sameNumberType(lower, upper) && sameNumberType(lower, step))) {
            throw new IllegalArgumentException("Upper bound, lower bound, and step must all have the same type");
        }
    }

    private static boolean sameNumberType(final Object left, final Object right) {
        return AggregationExpressions.typeName(left).equals(AggregationExpressions.typeName(right));
    }

    /**
     * Densifies documents in order. {@code full} takes the range from the input, end included; without
     * {@code full} and bounds every partition runs between its own extremes. What lies behind the last document of
     * a partition is added at the end.
     */
    private List<Document> densify(
            final List<Document> sorted, final boolean full, final Object lower, final Object upper) {
        final Map<AggregationKey, Series> partitions = new LinkedHashMap<>();
        Object minimum = lower;
        Object maximum = upper;
        boolean previousBelowRange = false;
        for (final Document document : sorted) {
            final Object value = position(document);
            if (value == null) {
                output.add(document);
                continue;
            }
            if (full) {
                minimum = minimum == null ? value : minimum;
                maximum = value;
            }
            final Document template = template(document);
            final AggregationKey key = new AggregationKey(template);
            final int compared = minimum == null ? 0 : MongoValueComparator.compare(value, minimum);
            final boolean belowRange = compared < 0;
            if (belowRange && previousBelowRange) {
                // The server only starts a partition below the range right after a document that is not below it.
                output.add(document);
                continue;
            }
            previousBelowRange = belowRange;
            final Series series = partitions.computeIfAbsent(key, ignored -> new Series(template));
            if (series.next == null && !belowRange) {
                final boolean anchored = compared == 0 && (!full || partitions.size() == 1);
                series.next = anchored ? value : realign(minimum);
            }
            if (series.next != null) {
                generate(
                        series,
                        upper != null && MongoValueComparator.compare(upper, value) < 0 ? upper : value,
                        false);
                skipTo(series, value);
            }
            output.add(document);
        }
        if (partitions.isEmpty() && lower != null) {
            partitions.put(new AggregationKey(null), new Series(new Document()));
        }
        if (maximum != null) {
            for (final Series series : partitions.values()) {
                if (series.next == null) {
                    series.next = lower;
                }
                generate(series, maximum, false);
                if (full && reaches(series, minimum, maximum)) {
                    generate(series, maximum, true);
                }
            }
        }
        return output;
    }

    // For a partition that begins inside the range the server steps back from the start and forward again, which
    // may pull a month-end date to the last day of a shorter month.
    private Object realign(final Object start) {
        return unit == null ? start : advance(AggregationWindowStages.offset(start, -step.longValue(), unit));
    }

    // The end of the full range is written only if the steps from its realigned start hit it.
    private boolean reaches(final Series series, final Object start, final Object end) {
        if (MongoValueComparator.compare(series.next, end) != 0) {
            return false;
        }
        Object position = realign(start);
        while (MongoValueComparator.compare(position, end) < 0) {
            position = advance(position);
        }
        return MongoValueComparator.compare(position, end) == 0;
    }

    private Object advance(final Object value) {
        return AggregationWindowStages.offset(value, step, unit);
    }

    private void generate(final Series series, final Object limit, final boolean inclusive) {
        while (true) {
            final int compared = MongoValueComparator.compare(series.next, limit);
            if (compared > 0 || (compared == 0 && !inclusive)) {
                return;
            }
            if (++generated > MAX_GENERATED) {
                throw new IllegalArgumentException(
                        "Generated " + MAX_GENERATED + " documents in $densify, which is over the limit");
            }
            output.add(AggregationProjection.withField(series.template, field, series.next));
            series.next = advance(series.next);
        }
    }

    private void skipTo(final Series series, final Object value) {
        if (MongoValueComparator.compare(series.next, value) == 0) {
            series.next = advance(series.next);
        }
    }

    private Document template(final Document document) {
        final Map<String, Object> values = new LinkedHashMap<>();
        for (final String name : partitionFields) {
            values.put(name, AggregationExpressions.resolvePath(document, name));
        }
        return AggregationProjection.withFields(new Document(), values);
    }

    private Object position(final Document document) {
        final Object value =
                AggregationExpressions.nullIfMissing(AggregationExpressions.resolvePath(document, field));
        if (value == null) {
            return null;
        }
        final boolean date = AggregationExpressions.isDate(value);
        if (!date && !(value instanceof Number)) {
            throw new IllegalArgumentException("Densify field type must be numeric or a date");
        }
        if (date != (unit != null)) {
            throw new IllegalArgumentException(date
                    ? "Encountered date densify value in collection when step does not have a date unit."
                    : "Encountered numeric densify value in collection when step has a date unit.");
        }
        return value;
    }
}
