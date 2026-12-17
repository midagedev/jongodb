package org.jongodb.engine;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import org.bson.Document;

public final class AggregationPipeline {
    @FunctionalInterface
    public interface CollectionResolver {
        Iterable<Document> resolve(String collectionName);
    }

    private static final CollectionResolver UNSUPPORTED_COLLECTION_RESOLVER =
            collectionName -> {
                throw new UnsupportedFeatureException(
                        "aggregation.cross_collection_resolver",
                        "stage requires collection resolver: " + requireText(collectionName, "collectionName"));
            };

    private static final Set<String> NOT_IN_FACET = Set.of(
            "$facet", "$out", "$merge", "$documents", "$collStats", "$indexStats", "$geoNear", "$search");

    record Context(CollectionResolver resolver, CollationSupport.Config collation) {}

    private AggregationPipeline() {}

    public static List<Document> execute(final List<Document> source, final List<Document> pipeline) {
        return execute(source, pipeline, UNSUPPORTED_COLLECTION_RESOLVER, CollationSupport.Config.simple());
    }

    public static List<Document> execute(final Iterable<Document> source, final List<Document> pipeline) {
        return execute(source, pipeline, UNSUPPORTED_COLLECTION_RESOLVER, CollationSupport.Config.simple());
    }

    public static List<Document> execute(
            final List<Document> source,
            final List<Document> pipeline,
            final CollectionResolver collectionResolver) {
        return execute(source, pipeline, collectionResolver, CollationSupport.Config.simple());
    }

    public static List<Document> execute(
            final Iterable<Document> source,
            final List<Document> pipeline,
            final CollectionResolver collectionResolver) {
        return execute(source, pipeline, collectionResolver, CollationSupport.Config.simple());
    }

    public static List<Document> execute(
            final List<Document> source,
            final List<Document> pipeline,
            final CollectionResolver collectionResolver,
            final CollationSupport.Config collation) {
        return execute((Iterable<Document>) source, pipeline, collectionResolver, collation);
    }

    public static List<Document> execute(
            final Iterable<Document> source,
            final List<Document> pipeline,
            final CollectionResolver collectionResolver,
            final CollationSupport.Config collation) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(pipeline, "pipeline");
        Objects.requireNonNull(collectionResolver, "collectionResolver");
        Objects.requireNonNull(collation, "collation");

        return open(documents(source), pipeline, new Context(collectionResolver, collation), false);
    }

    /** Runs a pipeline without a collection, which has to start with {@code $documents}. */
    public static List<Document> executeWithoutCollection(
            final List<Document> pipeline,
            final CollectionResolver collectionResolver,
            final CollationSupport.Config collation) {
        return open(List.of(), pipeline, new Context(collectionResolver, collation), true);
    }

    private static List<Document> open(
            final List<Document> source,
            final List<Document> pipeline,
            final Context context,
            final boolean collectionless) {
        final boolean openedNow = AggregationExpressions.openCommandNow();
        try {
            return AggregationExpressions.withCollation(context.collation(), () -> {
                final List<Document> results = run(source, pipeline, context, collectionless);
                final List<Document> output = new ArrayList<>(results.size());
                for (final Document document : results) {
                    output.add(DocumentCopies.copy(document));
                }
                return List.copyOf(output);
            });
        } finally {
            AggregationExpressions.closeCommandNow(openedNow);
        }
    }

    /** Runs the stages of a pipeline; stages never modify the documents they are given. */
    static List<Document> run(
            final List<Document> source,
            final List<Document> pipeline,
            final Context context,
            final boolean collectionless) {
        final CollationSupport.Config collation = context.collation();
        List<Document> working = source;
        boolean first = true;
        for (final Document stage : pipeline) {
            if (stage == null) {
                throw new IllegalArgumentException("pipeline stages must not contain null");
            }
            if (stage.size() != 1) {
                throw new IllegalArgumentException("each pipeline stage must contain exactly one field");
            }

            final String stageName = stage.keySet().iterator().next();
            final Object definition = stage.get(stageName);
            working = switch (stageName) {
                case "$match" -> match(working, definition, "$match stage requires a document", collation);
                case "$project" -> applyProject(working, definition);
                case "$group" -> applyGroup(working, definition);
                case "$sort" -> AggregationSort.parse(definition, "$sort", collation).sort(working);
                case "$limit" -> applyLimit(working, definition);
                case "$skip" -> applySkip(working, definition);
                case "$unwind" -> applyUnwind(working, definition);
                case "$count" -> applyCount(working, definition);
                case "$addFields", "$set" -> applyAddFields(working, definition, stageName);
                case "$unset" -> applyUnset(working, definition);
                case "$sortByCount" -> applySortByCount(working, definition);
                case "$replaceRoot" -> applyReplaceRoot(working, definition);
                case "$replaceWith" -> replaceRoot(
                        working, definition, "$replaceWith expression must evaluate to a document");
                case "$facet" -> applyFacet(working, definition, context);
                case "$lookup" -> AggregationLookupStages.lookup(working, definition, context);
                case "$graphLookup" -> AggregationLookupStages.graphLookup(working, definition, context);
                case "$unionWith" -> AggregationLookupStages.unionWith(working, definition, context);
                case "$setWindowFields" -> AggregationWindowStages.setWindowFields(working, definition, collation);
                case "$fill" -> AggregationWindowStages.fill(working, definition, collation);
                case "$densify" -> AggregationDensify.apply(working, definition, collation);
                case "$bucket" -> AggregationBucketStages.bucket(working, definition);
                case "$bucketAuto" -> AggregationBucketStages.bucketAuto(working, definition);
                case "$redact" -> AggregationRedact.apply(working, definition);
                case "$sample" -> applySample(working, definition);
                case "$documents" -> applyDocuments(definition, first && collectionless);
                case "$collStats", "$indexStats" -> throw new IllegalArgumentException(
                        stageName + " is only valid as the first stage in a pipeline");
                default -> throw new UnsupportedFeatureException(
                        "aggregation.stage." + stageName,
                        "unsupported aggregation stage: " + stageName);
            };
            first = false;
        }
        return working;
    }

    static List<Document> match(
            final List<Document> input,
            final Object definition,
            final String errorMessage,
            final CollationSupport.Config collation) {
        final Document filter = requireDocument(definition, errorMessage);
        QueryMatcher.validate(filter);
        final List<Document> output = new ArrayList<>();
        for (final Document document : input) {
            if (QueryMatcher.matches(document, filter, collation)) {
                output.add(document);
            }
        }
        return output;
    }

    private static List<Document> applyProject(final List<Document> input, final Object stageDefinition) {
        return project(
                input,
                AggregationProjection.project(
                        requireDocument(stageDefinition, "$project stage requires a document")));
    }

    private static List<Document> applyAddFields(
            final List<Document> input, final Object stageDefinition, final String stageName) {
        return project(
                input,
                AggregationProjection.addFields(
                        requireDocument(stageDefinition, stageName + " stage requires a document"), stageName));
    }

    private static List<Document> applyUnset(final List<Document> input, final Object stageDefinition) {
        final List<?> fields = stageDefinition instanceof List<?> list ? list : Collections.singletonList(stageDefinition);
        if (fields.isEmpty()) {
            throw new IllegalArgumentException("$unset stage array must not be empty");
        }
        final List<String> paths = new ArrayList<>(fields.size());
        for (final Object field : fields) {
            if (!(field instanceof String path)) {
                throw new IllegalArgumentException("$unset stage requires a string or an array of strings");
            }
            paths.add(path);
        }
        return project(input, AggregationProjection.unset(paths));
    }

    private static List<Document> project(final List<Document> input, final AggregationProjection projection) {
        final List<Document> output = new ArrayList<>(input.size());
        for (final Document source : input) {
            output.add(projection.apply(source));
        }
        return output;
    }

    private static List<Document> applyGroup(final List<Document> input, final Object stageDefinition) {
        final Document definition = requireDocument(stageDefinition, "$group stage requires a document");
        if (!definition.containsKey("_id")) {
            throw new IllegalArgumentException("$group requires an _id field");
        }
        final List<AggregationAccumulators.Accumulator> accumulators =
                AggregationAccumulators.parseAll(definition);
        final List<Document> output = new ArrayList<>();
        for (final Map.Entry<AggregationKey, List<Document>> group : group(input, definition.get("_id")).entrySet()) {
            final Object id = group.getKey().value();
            final Document aggregate = new Document("_id", id);
            for (final AggregationAccumulators.Accumulator accumulator : accumulators) {
                aggregate.put(
                        accumulator.outputField(),
                        AggregationAccumulators.evaluate(accumulator, group.getValue(), id));
            }
            output.add(aggregate);
        }
        return output;
    }

    private static Map<AggregationKey, List<Document>> group(final List<Document> input, final Object expression) {
        final String soleField = expression instanceof Map<?, ?> map && map.size() == 1
                ? String.valueOf(map.keySet().iterator().next())
                : null;
        final boolean nullForAbsent = soleField != null && !soleField.startsWith("$");
        final Map<AggregationKey, List<Document>> groups = new LinkedHashMap<>();
        for (final Document source : input) {
            Object id = AggregationExpressions.nullIfMissing(AggregationExpressions.evaluate(source, expression));
            if (nullForAbsent && ((Map<?, ?>) id).isEmpty()) {
                // A key document of one field reports an absent value as null; longer ones leave the field out.
                id = new Document(soleField, null);
            }
            groups.computeIfAbsent(new AggregationKey(id), ignored -> new ArrayList<>()).add(source);
        }
        return groups;
    }

    private static List<Document> applySortByCount(final List<Document> input, final Object expression) {
        final boolean valid = expression instanceof String path
                ? path.startsWith("$")
                : expression instanceof Map<?, ?> map
                        && map.size() == 1
                        && String.valueOf(map.keySet().iterator().next()).startsWith("$");
        if (!valid) {
            throw new IllegalArgumentException(
                    "the sortByCount field must be defined as a $-prefixed path or an expression");
        }
        final List<Document> output = new ArrayList<>();
        group(input, expression).forEach((key, sources) ->
                output.add(new Document("_id", key.value()).append("count", sources.size())));
        output.sort((left, right) -> {
            final int compared = Integer.compare(right.getInteger("count"), left.getInteger("count"));
            return compared != 0
                    ? compared
                    : AggregationExpressions.compareValues(left.get("_id"), right.get("_id"));
        });
        return output;
    }

    private static List<Document> applyLimit(final List<Document> input, final Object stageDefinition) {
        final long limit = readNonNegative(stageDefinition, "$limit must be a positive integer");
        if (limit == 0) {
            throw new IllegalArgumentException("the limit must be positive");
        }
        return limit >= input.size() ? input : input.subList(0, (int) limit);
    }

    private static List<Document> applySkip(final List<Document> input, final Object stageDefinition) {
        final long skip = readNonNegative(stageDefinition, "$skip must be a non-negative integer");
        return skip >= input.size() ? List.of() : input.subList((int) skip, input.size());
    }

    private static long readNonNegative(final Object value, final String errorMessage) {
        if (!(value instanceof Number number)
                || !(number.doubleValue() >= 0d && number.doubleValue() <= Long.MAX_VALUE)
                || Math.rint(number.doubleValue()) != number.doubleValue()) {
            throw new IllegalArgumentException(errorMessage);
        }
        return number.longValue();
    }

    private static List<Document> applySample(final List<Document> input, final Object stageDefinition) {
        final Map<String, Object> definition =
                AggregationBucketStages.definition(stageDefinition, "$sample", Set.of("size"));
        if (!(definition.get("size") instanceof Number size)) {
            throw new IllegalArgumentException("$sample requires a numeric size");
        }
        if (!(size.doubleValue() >= 0d)) {
            throw new IllegalArgumentException("size argument to $sample must not be negative");
        }
        final List<Document> shuffled = new ArrayList<>(input);
        Collections.shuffle(shuffled);
        return size.longValue() >= shuffled.size() ? shuffled : shuffled.subList(0, size.intValue());
    }

    private static List<Document> applyDocuments(final Object expression, final boolean allowed) {
        if (!allowed) {
            throw new IllegalArgumentException(
                    "$documents is only valid as the first stage of a pipeline without a collection");
        }
        if (!(AggregationExpressions.evaluate(new Document(), expression) instanceof List<?> items)) {
            throw new IllegalArgumentException("$documents requires an array of documents");
        }
        final List<Document> output = new ArrayList<>(items.size());
        for (final Object item : items) {
            output.add(requireDocument(item, "elements within the array passed to $documents must be objects"));
        }
        return output;
    }

    private static List<Document> applyUnwind(final List<Document> input, final Object stageDefinition) {
        final UnwindSpec unwindSpec = parseUnwindSpec(stageDefinition);
        final List<Document> output = new ArrayList<>();
        for (final Document source : input) {
            final PathValue pathValue = resolvePath(source, unwindSpec.path());
            if (!pathValue.present() || pathValue.value() == null) {
                if (unwindSpec.preserveNullAndEmptyArrays()) {
                    final Document preserved = DocumentCopies.copy(source);
                    setUnwindArrayIndex(preserved, unwindSpec, null);
                    output.add(preserved);
                }
                continue;
            }

            if (pathValue.value() instanceof List<?> listValue) {
                if (listValue.isEmpty()) {
                    if (unwindSpec.preserveNullAndEmptyArrays()) {
                        final Document preserved = DocumentCopies.copy(source);
                        removePath(preserved, unwindSpec.path());
                        setUnwindArrayIndex(preserved, unwindSpec, null);
                        output.add(preserved);
                    }
                    continue;
                }

                // Copied once without the array, so that unwinding stays linear in its length.
                final Document remainder = DocumentCopies.copy(withoutArray(source, unwindSpec.path()));
                for (int index = 0; index < listValue.size(); index++) {
                    final Object item = listValue.get(index);
                    final Document expanded = DocumentCopies.copy(remainder);
                    setPath(expanded, unwindSpec.path(), item);
                    setUnwindArrayIndex(expanded, unwindSpec, Long.valueOf(index));
                    output.add(expanded);
                }
                continue;
            }

            final Document expanded = DocumentCopies.copy(source);
            setPath(expanded, unwindSpec.path(), pathValue.value());
            setUnwindArrayIndex(expanded, unwindSpec, null);
            output.add(expanded);
        }
        return output;
    }

    private static Document withoutArray(final Document source, final String path) {
        final int dot = path.indexOf('.');
        final String name = dot < 0 ? path : path.substring(0, dot);
        final Document reduced = new Document(source);
        reduced.put(name, dot < 0 ? null : withoutArray(copyMapToDocument((Map<?, ?>) source.get(name)), path.substring(dot + 1)));
        return reduced;
    }

    private static void setUnwindArrayIndex(
            final Document target,
            final UnwindSpec unwindSpec,
            final Long arrayIndex) {
        if (unwindSpec.includeArrayIndex() != null) {
            setPath(target, unwindSpec.includeArrayIndex(), arrayIndex);
        }
    }

    private static UnwindSpec parseUnwindSpec(final Object stageDefinition) {
        if (stageDefinition instanceof String pathExpression) {
            return new UnwindSpec(unwindPath(pathExpression), false, null);
        }

        final Document unwindDocument = requireDocument(stageDefinition, "$unwind stage requires a string or document");
        AggregationBucketStages.definition(
                unwindDocument, "$unwind", Set.of("path", "preserveNullAndEmptyArrays", "includeArrayIndex"));
        final Object pathValue = unwindDocument.get("path");
        if (!(pathValue instanceof String pathExpression)) {
            throw new IllegalArgumentException("$unwind.path must be a string");
        }

        boolean preserveNullAndEmptyArrays = false;
        final Object preserveValue = unwindDocument.get("preserveNullAndEmptyArrays");
        if (preserveValue != null) {
            if (!(preserveValue instanceof Boolean preserve)) {
                throw new IllegalArgumentException("$unwind.preserveNullAndEmptyArrays must be a boolean");
            }
            preserveNullAndEmptyArrays = preserve;
        }
        String includeArrayIndex = null;
        if (unwindDocument.containsKey("includeArrayIndex")) {
            final Object includeArrayIndexValue = unwindDocument.get("includeArrayIndex");
            if (!(includeArrayIndexValue instanceof String includeArrayIndexName)
                    || includeArrayIndexName.isBlank()
                    || includeArrayIndexName.startsWith("$")) {
                throw new IllegalArgumentException(
                        "$unwind.includeArrayIndex must be a non-empty field name that does not start with '$'");
            }
            includeArrayIndex = includeArrayIndexName;
        }
        return new UnwindSpec(unwindPath(pathExpression), preserveNullAndEmptyArrays, includeArrayIndex);
    }

    private static String unwindPath(final String pathExpression) {
        if (pathExpression == null || pathExpression.length() < 2 || !pathExpression.startsWith("$")) {
            throw new IllegalArgumentException("$unwind path must be a non-empty string starting with '$'");
        }
        AggregationProjection.requireFieldPath(pathExpression.substring(1), "$unwind");
        return pathExpression.substring(1);
    }

    private static List<Document> applyCount(final List<Document> input, final Object stageDefinition) {
        if (!(stageDefinition instanceof String fieldName)
                || fieldName.isBlank()
                || fieldName.startsWith("$")
                || fieldName.indexOf('.') >= 0) {
            throw new IllegalArgumentException(
                    "$count stage requires a non-empty field name without '$' prefix or '.'");
        }
        if (input.isEmpty()) {
            return List.of();
        }
        return List.of(new Document(fieldName, input.size()));
    }

    private static List<Document> applyReplaceRoot(final List<Document> input, final Object stageDefinition) {
        final Document definition = requireDocument(stageDefinition, "$replaceRoot stage requires a document");
        if (definition.size() != 1 || !definition.containsKey("newRoot")) {
            throw new IllegalArgumentException("$replaceRoot stage requires a single newRoot field");
        }
        return replaceRoot(
                input, definition.get("newRoot"), "$replaceRoot newRoot must evaluate to a document");
    }

    private static List<Document> replaceRoot(
            final List<Document> input,
            final Object expression,
            final String nonDocumentMessage) {
        final List<Document> output = new ArrayList<>(input.size());
        for (final Document source : input) {
            final Object evaluated = AggregationExpressions.evaluate(source, expression);
            if (!(evaluated instanceof Map<?, ?> mapValue)) {
                throw new IllegalArgumentException(nonDocumentMessage);
            }
            output.add(copyMapToDocument(mapValue));
        }
        return output;
    }

    private static List<Document> applyFacet(
            final List<Document> input, final Object stageDefinition, final Context context) {
        final Document facets = requireDocument(stageDefinition, "$facet stage requires a document");
        if (facets.isEmpty()) {
            throw new IllegalArgumentException("$facet stage must not be empty");
        }

        final Document result = new Document();
        for (final Map.Entry<String, Object> entry : facets.entrySet()) {
            final String name = entry.getKey();
            if (name.isEmpty() || name.startsWith("$") || name.indexOf('.') >= 0) {
                throw new IllegalArgumentException(
                        "$facet output names must not be empty, start with '$' or contain '.': '" + name + "'");
            }
            final List<Document> pipeline = pipeline(entry.getValue(), "$facet pipeline must be an array");
            for (final Document stage : pipeline) {
                for (final String stageName : stage.keySet()) {
                    if (NOT_IN_FACET.contains(stageName)) {
                        throw new IllegalArgumentException(
                                stageName + " is not allowed to be used within a $facet stage");
                    }
                }
            }
            result.put(name, run(input, pipeline, context, false));
        }
        return List.of(result);
    }

    static boolean containsFieldReference(final Object value) {
        return containsReference(value, path -> !path.startsWith("$$"));
    }

    /** Whether an expression holds a {@code $}-prefixed string accepted by the filter, outside {@code $literal}. */
    static boolean containsReference(final Object value, final Predicate<String> filter) {
        if (value instanceof String text) {
            return text.startsWith("$") && filter.test(text);
        }
        if (value instanceof Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (!"$literal".equals(entry.getKey()) && containsReference(entry.getValue(), filter)) {
                    return true;
                }
            }
        }
        if (value instanceof List<?> list) {
            for (final Object nested : list) {
                if (containsReference(nested, filter)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static PathValue resolvePath(final Object source, final String path) {
        if (path == null || path.isEmpty()) {
            return PathValue.missing();
        }

        final String[] segments = path.split("\\.");
        Object current = source;
        for (final String segment : segments) {
            if (!(current instanceof Map<?, ?> mapValue) || !mapValue.containsKey(segment)) {
                return PathValue.missing();
            }
            current = mapValue.get(segment);
        }
        return PathValue.present(current);
    }

    private static void removePath(final Document target, final String path) {
        if (path == null || path.isEmpty()) {
            return;
        }

        final String[] segments = path.split("\\.");
        @SuppressWarnings("unchecked")
        Map<String, Object> current = (Map<String, Object>) target;
        for (int index = 0; index < segments.length - 1; index++) {
            final Object next = current.get(segments[index]);
            if (!(next instanceof Map<?, ?> nextMap)) {
                return;
            }
            current = castStringMap(nextMap);
        }
        current.remove(segments[segments.length - 1]);
    }

    /** Sets a possibly dotted field; an array or scalar on the way gives way to a document. */
    static Document withNestedField(final Document source, final String path, final Object value) {
        final Document output = DocumentCopies.copy(source);
        setPath(output, path, value);
        return output;
    }

    private static void setPath(final Document target, final String path, final Object value) {
        final String[] segments = path.split("\\.");
        @SuppressWarnings("unchecked")
        Map<String, Object> current = (Map<String, Object>) target;
        for (int index = 0; index < segments.length - 1; index++) {
            final String segment = segments[index];
            final Object existing = current.get(segment);
            if (!(existing instanceof Map<?, ?> existingMap)) {
                final Document created = new Document();
                current.put(segment, created);
                current = created;
                continue;
            }
            current = castStringMap(existingMap);
        }
        current.put(segments[segments.length - 1], DocumentCopies.copyAny(value));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castStringMap(final Map<?, ?> source) {
        return (Map<String, Object>) source;
    }

    private static Document requireDocument(final Object value, final String errorMessage) {
        if (!(value instanceof Map<?, ?> mapValue)) {
            throw new IllegalArgumentException(errorMessage);
        }
        return copyMapToDocument(mapValue);
    }

    static List<Document> pipeline(final Object value, final String errorMessage) {
        if (!(value instanceof List<?> rawList)) {
            throw new IllegalArgumentException(errorMessage);
        }
        final List<Document> pipeline = new ArrayList<>(rawList.size());
        for (final Object stage : rawList) {
            pipeline.add(requireDocument(stage, "pipeline stages must be documents"));
        }
        return List.copyOf(pipeline);
    }

    static List<Document> documents(final Iterable<Document> source) {
        Objects.requireNonNull(source, "source");
        final List<Document> materialized = new ArrayList<>();
        for (final Document document : source) {
            if (document == null) {
                throw new IllegalArgumentException("source documents must not contain null");
            }
            materialized.add(document);
        }
        return materialized;
    }

    private static String requireText(final String value, final String fieldName) {
        final String normalized = value == null ? null : value.trim();
        if (normalized == null || normalized.isEmpty()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return normalized;
    }

    private static Document copyMapToDocument(final Map<?, ?> source) {
        final Document output = new Document();
        for (final Map.Entry<?, ?> entry : source.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw new IllegalArgumentException("document keys must be strings");
            }
            output.put(key, DocumentCopies.copyAny(entry.getValue()));
        }
        return output;
    }

    private record UnwindSpec(String path, boolean preserveNullAndEmptyArrays, String includeArrayIndex) {}

    private record PathValue(boolean present, Object value) {
        private static PathValue missing() {
            return new PathValue(false, null);
        }

        private static PathValue present(final Object value) {
            return new PathValue(true, value);
        }
    }
}
