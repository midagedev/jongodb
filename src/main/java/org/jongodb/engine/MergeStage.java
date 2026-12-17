package org.jongodb.engine;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;

/** Parsed {@code $merge} stage. */
public final class MergeStage {
    private static final Set<String> OPTIONS = Set.of("into", "on", "let", "whenMatched", "whenNotMatched");
    private static final Set<String> PIPELINE_STAGES =
            Set.of("$addFields", "$set", "$project", "$unset", "$replaceRoot", "$replaceWith");

    enum WhenMatched {
        REPLACE,
        KEEP_EXISTING,
        MERGE,
        FAIL,
        PIPELINE
    }

    enum WhenNotMatched {
        INSERT,
        DISCARD,
        FAIL
    }

    private final Target target;
    private final List<String> on;
    private final WhenMatched whenMatched;
    private final WhenNotMatched whenNotMatched;
    private final List<Document> pipeline;
    private final Map<String, Object> variables;

    /** Output collection of {@code $merge} and {@code $out}; {@code database} is {@code null} for the source's. */
    public record Target(String database, String collection) {
        public static Target parse(final Object definition, final String context) {
            if (definition instanceof String collection && !collection.isBlank()) {
                return new Target(null, collection);
            }
            if (definition instanceof Map<?, ?> map) {
                for (final Object option : map.keySet()) {
                    if (!"db".equals(option) && !"coll".equals(option)) {
                        throw new UnsupportedFeatureException(
                                "aggregation.stage.output." + option,
                                "unsupported " + context + " target option: " + option);
                    }
                }
                final Object database = map.get("db");
                if (map.get("coll") instanceof String collection
                        && !collection.isBlank()
                        && (!map.containsKey("db") || database instanceof String text && !text.isBlank())) {
                    return new Target((String) database, collection);
                }
            }
            throw new IllegalArgumentException(
                    context + " must be a collection name or a document with 'coll' and optionally 'db'");
        }
    }

    private MergeStage(
            final Target target,
            final List<String> on,
            final WhenMatched whenMatched,
            final WhenNotMatched whenNotMatched,
            final List<Document> pipeline,
            final Map<String, Object> variables) {
        this.target = target;
        this.on = on;
        this.whenMatched = whenMatched;
        this.whenNotMatched = whenNotMatched;
        this.pipeline = pipeline;
        this.variables = variables;
    }

    public static MergeStage parse(final Object definition) {
        if (!(definition instanceof Map<?, ?> options)) {
            return new MergeStage(
                    Target.parse(definition, "$merge"),
                    List.of("_id"),
                    WhenMatched.MERGE,
                    WhenNotMatched.INSERT,
                    List.of(),
                    Map.of());
        }
        for (final Object option : options.keySet()) {
            if (!OPTIONS.contains(option)) {
                throw new IllegalArgumentException("BSON field '$merge." + option + "' is an unknown field.");
            }
        }
        final Object rawWhenMatched = options.get("whenMatched");
        final List<Document> pipeline = rawWhenMatched instanceof List<?>
                ? AggregationPipeline.pipeline(rawWhenMatched, "$merge.whenMatched must be a string or an array")
                : List.of();
        for (final Document stage : pipeline) {
            if (stage.size() != 1 || !PIPELINE_STAGES.contains(stage.keySet().iterator().next())) {
                throw new IllegalArgumentException(
                        "only update stages are allowed in $merge.whenMatched, found " + stage.keySet());
            }
        }
        final WhenMatched whenMatched = rawWhenMatched instanceof List<?>
                ? WhenMatched.PIPELINE
                : switch (mode(options, "whenMatched", "merge")) {
                    case "replace" -> WhenMatched.REPLACE;
                    case "keepExisting" -> WhenMatched.KEEP_EXISTING;
                    case "merge" -> WhenMatched.MERGE;
                    case "fail" -> WhenMatched.FAIL;
                    default -> throw invalidMode("whenMatched", rawWhenMatched);
                };
        final WhenNotMatched whenNotMatched = switch (mode(options, "whenNotMatched", "insert")) {
            case "insert" -> WhenNotMatched.INSERT;
            case "discard" -> WhenNotMatched.DISCARD;
            case "fail" -> WhenNotMatched.FAIL;
            default -> throw invalidMode("whenNotMatched", options.get("whenNotMatched"));
        };
        return new MergeStage(
                Target.parse(options.get("into"), "$merge.into"),
                parseOn(options),
                whenMatched,
                whenNotMatched,
                pipeline,
                parseVariables(options, whenMatched));
    }

    private static String mode(final Map<?, ?> options, final String name, final String fallback) {
        if (!options.containsKey(name)) {
            return fallback;
        }
        if (!(options.get(name) instanceof String mode)) {
            throw invalidMode(name, options.get(name));
        }
        return mode;
    }

    private static IllegalArgumentException invalidMode(final String name, final Object value) {
        return new IllegalArgumentException(
                "Enumeration value '" + value + "' for field '$merge." + name + "' is not a valid value.");
    }

    private static List<String> parseOn(final Map<?, ?> options) {
        if (!options.containsKey("on")) {
            return List.of("_id");
        }
        final Object raw = options.get("on");
        final List<String> on = AggregationWindowStages.fieldList(
                raw instanceof String field ? List.of(field) : raw, "$merge.on");
        if (on.isEmpty()) {
            throw new IllegalArgumentException("If explicitly specifying $merge 'on', must include at least one field");
        }
        if (Set.copyOf(on).size() != on.size()) {
            throw new IllegalArgumentException("Found a duplicate field in $merge.on list");
        }
        return List.copyOf(on);
    }

    private static Map<String, Object> parseVariables(final Map<?, ?> options, final WhenMatched whenMatched) {
        final Map<String, Object> variables = new LinkedHashMap<>();
        if (whenMatched == WhenMatched.PIPELINE) {
            variables.put("new", "$$ROOT");
        }
        if (!options.containsKey("let")) {
            return variables;
        }
        if (!(options.get("let") instanceof Map<?, ?> let)) {
            throw new IllegalArgumentException("$merge.let must be a document");
        }
        if (whenMatched != WhenMatched.PIPELINE) {
            throw new IllegalArgumentException("Cannot use 'let' variables with this 'whenMatched' mode");
        }
        for (final Map.Entry<?, ?> entry : let.entrySet()) {
            final String name = AggregationExpressions.requireVariableName(entry.getKey(), "$merge.let");
            if ("new".equals(name) && !"$$ROOT".equals(entry.getValue())) {
                throw new IllegalArgumentException(
                        "'let' may not define a value for the reserved 'new' variable other than '$$ROOT'");
            }
            variables.put(name, entry.getValue());
        }
        return variables;
    }

    public Target target() {
        return target;
    }

    List<String> on() {
        return on;
    }

    WhenMatched whenMatched() {
        return whenMatched;
    }

    WhenNotMatched whenNotMatched() {
        return whenNotMatched;
    }

    /** Whether some unique index guarantees that at most one document matches. */
    boolean isCoveredBy(final Iterable<CollectionStore.IndexDefinition> indexes) {
        if (on.equals(List.of("_id"))) {
            return true;
        }
        for (final CollectionStore.IndexDefinition index : indexes) {
            if (index.unique()
                    && index.partialFilterExpression() == null
                    && index.collation() == null
                    && index.key().size() == on.size()
                    && index.key().keySet().containsAll(on)) {
                return true;
            }
        }
        return false;
    }

    /** The values an incoming document is matched by. */
    AggregationKey sourceKey(final Document source) {
        final List<Object> values = new ArrayList<>(on.size());
        for (final String path : on) {
            final Object value =
                    AggregationExpressions.nullIfMissing(AggregationExpressions.resolvePath(source, path));
            if ((value == null && !"_id".equals(path)) || value instanceof List<?>) {
                throw new IllegalArgumentException("$merge write error: 'on' field '" + path
                        + "' cannot be missing, null, undefined or an array");
            }
            values.add(value);
        }
        return new AggregationKey(values);
    }

    AggregationKey storedKey(final Document stored) {
        final List<Object> values = new ArrayList<>(on.size());
        for (final String path : on) {
            values.add(AggregationExpressions.nullIfMissing(AggregationExpressions.resolvePath(stored, path)));
        }
        return new AggregationKey(values);
    }

    /** The document that takes the place of {@code stored}, before the {@code _id} rules are applied. */
    Document matchedResult(final Document stored, final Document source) {
        return switch (whenMatched) {
            case REPLACE -> DocumentCopies.copy(source);
            case MERGE -> {
                final Document merged = DocumentCopies.copy(stored);
                merged.putAll(sortedFields(source));
                yield merged;
            }
            case PIPELINE -> {
                final Map<String, Object> bound = new LinkedHashMap<>();
                variables.forEach((name, expression) ->
                        bound.put(name, AggregationExpressions.evaluate(source, expression)));
                yield AggregationExpressions.withVariables(
                        bound, () -> AggregationPipeline.execute(List.of(stored), pipeline).get(0));
            }
            default -> stored;
        };
    }

    Document insertedResult(final Document source) {
        return whenMatched == WhenMatched.MERGE ? sortedFields(source) : DocumentCopies.copy(source);
    }

    // The server merges with a $set, which adds new fields in lexicographic order.
    private static Document sortedFields(final Document source) {
        final Document sorted = new Document();
        source.keySet().stream().sorted().forEach(name -> sorted.put(name, DocumentCopies.copyAny(source.get(name))));
        return sorted;
    }
}
