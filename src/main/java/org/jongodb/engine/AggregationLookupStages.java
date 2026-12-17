package org.jongodb.engine;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;

/** {@code $lookup}, {@code $graphLookup} and {@code $unionWith}. */
final class AggregationLookupStages {
    /** Documents of the foreign collection by the values an equality match on one field accepts. */
    private static final class ForeignIndex {
        private final List<Document> documents;
        private final Map<AggregationKey, BitSet> positions = new HashMap<>();

        private ForeignIndex(final List<Document> documents, final String path) {
            this.documents = documents;
            final String[] segments = AggregationProjection.requireFieldPath(path, "$lookup");
            final List<Object> values = new ArrayList<>();
            for (int index = 0; index < documents.size(); index++) {
                values.clear();
                collect(documents.get(index), segments, 0, true, values);
                for (final Object value : values) {
                    positions.computeIfAbsent(new AggregationKey(value), ignored -> new BitSet()).set(index);
                }
            }
        }

        private BitSet find(final Iterable<Object> values) {
            final BitSet found = new BitSet(documents.size());
            for (final Object value : values) {
                final BitSet matched = positions.get(new AggregationKey(value));
                if (matched != null) {
                    found.or(matched);
                }
            }
            return found;
        }
    }

    private AggregationLookupStages() {}

    static List<Document> lookup(
            final List<Document> input, final Object rawDefinition, final AggregationPipeline.Context context) {
        final Map<String, Object> definition = AggregationBucketStages.definition(
                rawDefinition,
                "$lookup",
                Set.of("from", "as", "localField", "foreignField", "pipeline", "let"));
        final String as = fieldOption(definition, "as", "$lookup");
        final boolean hasLocal = definition.containsKey("localField");
        if (hasLocal != definition.containsKey("foreignField")) {
            throw new IllegalArgumentException("$lookup localField and foreignField must be specified together");
        }
        final boolean hasPipeline = definition.containsKey("pipeline");
        if (!hasLocal && !hasPipeline) {
            throw new IllegalArgumentException("$lookup requires localField/foreignField or pipeline");
        }
        if (definition.containsKey("let") && !hasPipeline) {
            throw new IllegalArgumentException("$lookup with 'let' must also specify 'pipeline'");
        }
        final List<Document> pipeline = hasPipeline
                ? AggregationPipeline.pipeline(definition.get("pipeline"), "$lookup.pipeline must be an array")
                : List.of();
        final Map<String, Object> variables = variables(definition);
        final List<Document> foreign = source(definition, "from", "$lookup", pipeline, context);
        final boolean collectionless = !definition.containsKey("from");
        final String[] localPath =
                hasLocal ? AggregationProjection.requireFieldPath(fieldOption(definition, "localField", "$lookup"),
                        "$lookup") : null;
        final ForeignIndex index =
                hasLocal ? new ForeignIndex(foreign, fieldOption(definition, "foreignField", "$lookup")) : null;

        final List<Document> output = new ArrayList<>(input.size());
        for (final Document source : input) {
            List<Document> joined = foreign;
            if (index != null) {
                joined = new ArrayList<>();
                final BitSet matched = index.find(localValues(source, localPath));
                for (int position = matched.nextSetBit(0); position >= 0; position = matched.nextSetBit(position + 1)) {
                    joined.add(foreign.get(position));
                }
            }
            if (hasPipeline) {
                final Map<String, Object> bound = new LinkedHashMap<>();
                variables.forEach((name, expression) ->
                        bound.put(name, AggregationExpressions.evaluate(source, expression)));
                final List<Document> candidates = joined;
                joined = AggregationExpressions.withVariables(
                        bound, () -> AggregationPipeline.run(candidates, pipeline, context, collectionless));
            }
            output.add(AggregationPipeline.withNestedField(source, as, joined));
        }
        return output;
    }

    static List<Document> unionWith(
            final List<Document> input, final Object rawDefinition, final AggregationPipeline.Context context) {
        final Map<String, Object> definition = rawDefinition instanceof String collection
                ? Map.of("coll", collection)
                : AggregationBucketStages.definition(rawDefinition, "$unionWith", Set.of("coll", "pipeline"));
        final List<Document> pipeline = definition.containsKey("pipeline")
                ? AggregationPipeline.pipeline(definition.get("pipeline"), "$unionWith.pipeline must be an array")
                : List.of();
        final List<Document> foreign = source(definition, "coll", "$unionWith", pipeline, context);
        final List<Document> combined = new ArrayList<>(input);
        combined.addAll(AggregationPipeline.run(foreign, pipeline, context, !definition.containsKey("coll")));
        return combined;
    }

    static List<Document> graphLookup(
            final List<Document> input, final Object rawDefinition, final AggregationPipeline.Context context) {
        final Map<String, Object> definition = AggregationBucketStages.definition(
                rawDefinition,
                "$graphLookup",
                Set.of("from", "startWith", "connectFromField", "connectToField", "as", "maxDepth", "depthField",
                        "restrictSearchWithMatch"));
        final String from = stringOption(definition, "from", "$graphLookup");
        if (!definition.containsKey("startWith")) {
            throw new IllegalArgumentException("$graphLookup.startWith is required");
        }
        final String[] connectFrom = AggregationProjection.requireFieldPath(
                fieldOption(definition, "connectFromField", "$graphLookup"), "$graphLookup");
        final String connectTo = fieldOption(definition, "connectToField", "$graphLookup");
        final String as = fieldOption(definition, "as", "$graphLookup");
        final String depthField =
                definition.containsKey("depthField") ? fieldOption(definition, "depthField", "$graphLookup") : null;
        final long maxDepth =
                definition.containsKey("maxDepth") ? requireDepth(definition.get("maxDepth")) : Long.MAX_VALUE;

        List<Document> foreign = AggregationPipeline.documents(context.resolver().resolve(from));
        if (definition.containsKey("restrictSearchWithMatch")) {
            foreign = AggregationPipeline.match(
                    foreign,
                    definition.get("restrictSearchWithMatch"),
                    "$graphLookup.restrictSearchWithMatch must be a document",
                    context.collation());
        }
        final ForeignIndex index = new ForeignIndex(foreign, connectTo);

        final List<Document> output = new ArrayList<>(input.size());
        for (final Document source : input) {
            final Object start = AggregationExpressions.nullIfMissing(
                    AggregationExpressions.evaluate(source, definition.get("startWith")));
            List<Object> frontier = new ArrayList<>();
            if (start instanceof List<?> seeds) {
                frontier.addAll(seeds);
            } else {
                frontier.add(start);
            }
            final BitSet visited = new BitSet(foreign.size());
            final Set<AggregationKey> searched = new HashSet<>();
            final List<Document> reached = new ArrayList<>();
            for (long depth = 0; !frontier.isEmpty() && depth <= maxDepth; depth++) {
                final BitSet matched = index.find(frontier);
                matched.andNot(visited);
                visited.or(matched);
                final List<Object> next = new ArrayList<>();
                for (int position = matched.nextSetBit(0); position >= 0; position = matched.nextSetBit(position + 1)) {
                    final Document document = foreign.get(position);
                    reached.add(depthField == null
                            ? document
                            : AggregationPipeline.withNestedField(document, depthField, depth));
                    final List<Object> values = new ArrayList<>();
                    collect(document, connectFrom, 0, false, values);
                    for (final Object value : values) {
                        if (searched.add(new AggregationKey(value))) {
                            next.add(value);
                        }
                    }
                }
                frontier = next;
            }
            output.add(AggregationPipeline.withNestedField(source, as, reached));
        }
        return output;
    }

    private static long requireDepth(final Object value) {
        if (!(value instanceof Number number)
                || Math.rint(number.doubleValue()) != number.doubleValue()
                || number.doubleValue() < 0d) {
            throw new IllegalArgumentException("$graphLookup.maxDepth must be a non-negative integer");
        }
        return number.longValue();
    }

    // Without a collection the pipeline itself has to produce the documents.
    private static List<Document> source(
            final Map<String, Object> definition,
            final String option,
            final String stage,
            final List<Document> pipeline,
            final AggregationPipeline.Context context) {
        if (definition.containsKey(option)) {
            return AggregationPipeline.documents(context.resolver().resolve(stringOption(definition, option, stage)));
        }
        if (pipeline.isEmpty() || !pipeline.get(0).containsKey("$documents")) {
            throw new IllegalArgumentException(stage + "." + option + " must be a string");
        }
        return List.of();
    }

    private static Map<String, Object> variables(final Map<String, Object> definition) {
        if (!definition.containsKey("let")) {
            return Map.of();
        }
        if (!(definition.get("let") instanceof Map<?, ?> let)) {
            throw new IllegalArgumentException("$lookup.let must be a document");
        }
        final Map<String, Object> variables = new LinkedHashMap<>();
        let.forEach((name, expression) ->
                variables.put(AggregationExpressions.requireVariableName(name, "$lookup.let"), expression));
        return variables;
    }

    private static String stringOption(
            final Map<String, Object> definition, final String option, final String stage) {
        if (!(definition.get(option) instanceof String text) || text.isBlank()) {
            throw new IllegalArgumentException(stage + "." + option + " must be a string");
        }
        return text;
    }

    private static String fieldOption(
            final Map<String, Object> definition, final String option, final String stage) {
        final String path = stringOption(definition, option, stage);
        AggregationProjection.requireFieldPath(path, stage);
        return path;
    }

    private static List<Object> localValues(final Document source, final String[] path) {
        final List<Object> values = new ArrayList<>();
        collect(source, path, 0, false, values);
        if (values.isEmpty()) {
            values.add(null);
        }
        return values;
    }

    /**
     * Collects the values at a path through arrays. An array at the end yields its elements. The foreign side also
     * offers the array itself, and {@code null} where the field is absent, as an equality match does.
     */
    private static void collect(
            final Object current,
            final String[] path,
            final int index,
            final boolean foreign,
            final List<Object> values) {
        if (index == path.length) {
            if (current instanceof List<?> list) {
                values.addAll(list);
                if (foreign) {
                    values.add(list);
                }
            } else {
                values.add(current);
            }
            return;
        }
        if (current instanceof Map<?, ?> map) {
            if (map.containsKey(path[index])) {
                collect(map.get(path[index]), path, index + 1, foreign, values);
            } else if (foreign) {
                values.add(null);
            }
            return;
        }
        if (current instanceof List<?> list) {
            final int position = AggregationSort.arrayPosition(path[index]);
            if (position >= 0 && position < list.size()) {
                collect(list.get(position), path, index + 1, foreign, values);
            }
            for (final Object element : list) {
                if (element instanceof Map<?, ?> map && (position < 0 || map.containsKey(path[index]))) {
                    collect(map, path, index, foreign, values);
                }
            }
            return;
        }
        if (foreign) {
            values.add(null);
        }
    }
}
