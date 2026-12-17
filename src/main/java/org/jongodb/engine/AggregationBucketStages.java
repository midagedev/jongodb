package org.jongodb.engine;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;

/** {@code $bucket} and {@code $bucketAuto}. */
final class AggregationBucketStages {
    private record Entry(Object value, Document document) {}

    private static final class Bucket {
        private Object minimum;
        private Object maximum;
        private final List<Document> documents = new ArrayList<>();

        private Bucket(final Entry first) {
            minimum = first.value();
            maximum = first.value();
        }

        private void add(final Entry entry) {
            maximum = entry.value();
            documents.add(entry.document());
        }
    }

    private AggregationBucketStages() {}

    static List<Document> bucket(final List<Document> input, final Object rawDefinition) {
        final Map<String, Object> definition = definition(
                rawDefinition, "$bucket", Set.of("groupBy", "boundaries", "default", "output"));
        if (!definition.containsKey("groupBy") || !definition.containsKey("boundaries")) {
            throw new IllegalArgumentException("$bucket requires 'groupBy' and 'boundaries' to be specified.");
        }
        final Object groupBy = requireGroupBy(definition.get("groupBy"), "$bucket");
        final List<Object> boundaries = boundaries(definition.get("boundaries"));
        final boolean hasDefault = definition.containsKey("default");
        final Object defaultId = hasDefault ? constant(definition.get("default"), "$bucket 'default'") : null;
        final Object first = boundaries.get(0);
        final Object last = boundaries.get(boundaries.size() - 1);
        if (hasDefault
                && sameType(defaultId, first)
                && AggregationExpressions.compareValues(defaultId, first) >= 0
                && AggregationExpressions.compareValues(defaultId, last) < 0) {
            throw new IllegalArgumentException(
                    "The $bucket 'default' field must be less than the lowest boundary or greater than or equal to"
                            + " the highest boundary.");
        }
        final List<AggregationAccumulators.Accumulator> output = output(definition, "$bucket");

        final Map<AggregationKey, List<Document>> buckets = new LinkedHashMap<>();
        for (final Document source : input) {
            final Object value = AggregationExpressions.evaluate(source, groupBy);
            Object id = null;
            boolean found = false;
            if (AggregationExpressions.compareValues(value, first) >= 0
                    && AggregationExpressions.compareValues(value, last) < 0) {
                for (int index = boundaries.size() - 2; !found; index--) {
                    if (AggregationExpressions.compareValues(value, boundaries.get(index)) >= 0) {
                        id = boundaries.get(index);
                        found = true;
                    }
                }
            } else if (hasDefault) {
                id = defaultId;
            } else {
                throw new IllegalArgumentException(
                        "$switch could not find a matching branch for an input, and no default was specified.");
            }
            buckets.computeIfAbsent(new AggregationKey(id), ignored -> new ArrayList<>()).add(source);
        }

        final List<AggregationKey> ids = new ArrayList<>(buckets.keySet());
        ids.sort((left, right) -> AggregationExpressions.compareValues(left.value(), right.value()));
        final List<Document> result = new ArrayList<>(ids.size());
        for (final AggregationKey id : ids) {
            result.add(accumulate(id.value(), output, buckets.get(id)));
        }
        return result;
    }

    private static List<Object> boundaries(final Object raw) {
        if (!(raw instanceof List<?> expressions)) {
            throw new IllegalArgumentException("The $bucket 'boundaries' field must be an array");
        }
        if (expressions.size() < 2) {
            throw new IllegalArgumentException("The $bucket 'boundaries' field must have at least 2 values");
        }
        final List<Object> boundaries = new ArrayList<>(expressions.size());
        for (final Object expression : expressions) {
            final Object value = constant(expression, "$bucket 'boundaries'");
            if (!boundaries.isEmpty()) {
                final Object previous = boundaries.get(boundaries.size() - 1);
                if (!sameType(previous, value)) {
                    throw new IllegalArgumentException(
                            "All values in the the 'boundaries' option to $bucket must have the same type.");
                }
                if (AggregationExpressions.compareValues(previous, value) >= 0) {
                    throw new IllegalArgumentException(
                            "The 'boundaries' option to $bucket must be sorted in ascending order.");
                }
            }
            boundaries.add(value);
        }
        return boundaries;
    }

    private static boolean sameType(final Object left, final Object right) {
        return left instanceof Number
                ? right instanceof Number
                : AggregationExpressions.typeName(left).equals(AggregationExpressions.typeName(right));
    }

    static List<Document> bucketAuto(final List<Document> input, final Object rawDefinition) {
        final Map<String, Object> definition = definition(
                rawDefinition, "$bucketAuto", Set.of("groupBy", "buckets", "granularity", "output"));
        if (!definition.containsKey("groupBy") || !definition.containsKey("buckets")) {
            throw new IllegalArgumentException("$bucketAuto requires 'groupBy' and 'buckets' to be specified");
        }
        final Object groupBy = requireGroupBy(definition.get("groupBy"), "$bucketAuto");
        if (!(definition.get("buckets") instanceof Number requested)
                || Math.rint(requested.doubleValue()) != requested.doubleValue()
                || Math.abs(requested.doubleValue()) > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "The $bucketAuto 'buckets' field must be representable as a 32-bit integer");
        }
        final int bucketCount = requested.intValue();
        if (bucketCount <= 0) {
            throw new IllegalArgumentException(
                    "The $bucketAuto 'buckets' field must be greater than 0, but found: " + bucketCount);
        }
        final GranularityRounder rounder = definition.containsKey("granularity")
                ? GranularityRounder.named(definition.get("granularity"))
                : null;
        final List<AggregationAccumulators.Accumulator> output = output(definition, "$bucketAuto");

        final List<Entry> sorted = new ArrayList<>(input.size());
        for (final Document source : input) {
            final Object value =
                    AggregationExpressions.nullIfMissing(AggregationExpressions.evaluate(source, groupBy));
            if (rounder != null) {
                rounder.requireRoundable(value);
            }
            sorted.add(new Entry(value, source));
        }
        sorted.sort((left, right) -> AggregationExpressions.compareValues(left.value(), right.value()));

        final long targetSize = Math.max(1L, Math.round((double) sorted.size() / bucketCount));
        final List<Document> result = new ArrayList<>();
        Object previousMaximum = null;
        int position = 0;
        for (int number = 1; position < sorted.size(); number++) {
            final Bucket bucket = new Bucket(sorted.get(position));
            bucket.add(sorted.get(position++));
            for (long size = 1; position < sorted.size() && (size < targetSize || number == bucketCount); size++) {
                bucket.add(sorted.get(position++));
            }
            if (rounder == null) {
                while (position < sorted.size()
                        && AggregationExpressions.valuesEqual(bucket.maximum, sorted.get(position).value())) {
                    bucket.add(sorted.get(position++));
                }
                if (position < sorted.size()) {
                    bucket.maximum = sorted.get(position).value();
                }
            } else {
                final Number boundary = rounder.roundUp(bucket.maximum);
                while (position < sorted.size()
                        && AggregationExpressions.compareValues(boundary, sorted.get(position).value()) > 0) {
                    bucket.add(sorted.get(position++));
                }
                bucket.minimum = previousMaximum == null ? rounder.roundDown(bucket.minimum) : previousMaximum;
                // A bucket of zeros ends where the next one starts.
                bucket.maximum = BsonNumbers.isZero(boundary) && position < sorted.size()
                        ? rounder.roundDown(sorted.get(position).value())
                        : boundary;
                previousMaximum = bucket.maximum;
            }
            result.add(accumulate(
                    new Document("min", bucket.minimum).append("max", bucket.maximum), output, bucket.documents));
        }
        return result;
    }

    private static Document accumulate(
            final Object id,
            final List<AggregationAccumulators.Accumulator> accumulators,
            final List<Document> documents) {
        final Document result = new Document("_id", DocumentCopies.copyAny(id));
        for (final AggregationAccumulators.Accumulator accumulator : accumulators) {
            result.put(accumulator.outputField(), AggregationAccumulators.evaluate(accumulator, documents, id));
        }
        return result;
    }

    private static List<AggregationAccumulators.Accumulator> output(
            final Map<String, Object> definition, final String stage) {
        if (!definition.containsKey("output")) {
            return AggregationAccumulators.parseAll(Map.of("count", new Document("$sum", 1)));
        }
        if (!(definition.get("output") instanceof Map<?, ?> output)) {
            throw new IllegalArgumentException("The " + stage + " 'output' field must be an object");
        }
        return AggregationAccumulators.parseAll(AggregationExpressions.stringMap(output));
    }

    private static Object requireGroupBy(final Object expression, final String stage) {
        final boolean valid = expression instanceof String path
                ? path.startsWith("$")
                : expression instanceof Map<?, ?> map
                        && map.size() == 1
                        && String.valueOf(map.keySet().iterator().next()).startsWith("$");
        if (!valid) {
            throw new IllegalArgumentException("The " + stage
                    + " 'groupBy' field must be defined as a $-prefixed path or an expression");
        }
        return expression;
    }

    private static Object constant(final Object expression, final String what) {
        if (AggregationPipeline.containsFieldReference(expression)) {
            throw new IllegalArgumentException(what + " must be a constant expression");
        }
        return AggregationExpressions.nullIfMissing(AggregationExpressions.evaluate(new Document(), expression));
    }

    static Map<String, Object> definition(final Object raw, final String stage, final Set<String> options) {
        if (!(raw instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException("Argument to " + stage + " stage must be an object");
        }
        for (final Object option : map.keySet()) {
            if (!options.contains(option)) {
                throw new IllegalArgumentException("Unrecognized option to " + stage + ": " + option);
            }
        }
        return Collections.unmodifiableMap(AggregationExpressions.stringMap(map));
    }
}
