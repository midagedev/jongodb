package org.jongodb.engine;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;

/** {@code $redact}: keeps, prunes or descends into every subdocument. */
final class AggregationRedact {
    private static final String KEEP = "keep";
    private static final String PRUNE = "prune";
    private static final String DESCEND = "descend";

    private AggregationRedact() {}

    static List<Document> apply(final List<Document> input, final Object expression) {
        final List<Document> output = new ArrayList<>(input.size());
        for (final Document source : input) {
            final Map<String, Object> variables = new HashMap<>();
            variables.put("ROOT", source);
            variables.put("KEEP", KEEP);
            variables.put("PRUNE", PRUNE);
            variables.put("DESCEND", DESCEND);
            final Document redacted =
                    AggregationExpressions.withVariables(variables, () -> redact(source, expression));
            if (redacted != null) {
                output.add(redacted);
            }
        }
        return output;
    }

    private static Document redact(final Document level, final Object expression) {
        final Object decision = AggregationExpressions.evaluate(level, expression);
        if (KEEP.equals(decision)) {
            return level;
        }
        if (PRUNE.equals(decision)) {
            return null;
        }
        if (!DESCEND.equals(decision)) {
            throw new IllegalArgumentException("$redact's expression should not return anything aside from the"
                    + " variables $$KEEP, $$DESCEND, and $$PRUNE, but returned a value of type "
                    + AggregationExpressions.typeName(decision));
        }
        final Document output = new Document();
        for (final Map.Entry<String, Object> entry : level.entrySet()) {
            final Object value = redactValue(entry.getValue(), expression);
            if (value != null || entry.getValue() == null) {
                output.put(entry.getKey(), value);
            }
        }
        return output;
    }

    /** Returns {@code null} for a pruned document. */
    private static Object redactValue(final Object value, final Object expression) {
        if (value instanceof Map<?, ?> map) {
            final Document nested = new Document();
            map.forEach((key, item) -> nested.put(String.valueOf(key), item));
            return redact(nested, expression);
        }
        if (value instanceof List<?> list) {
            final List<Object> output = new ArrayList<>(list.size());
            for (final Object element : list) {
                final Object redacted = redactValue(element, expression);
                if (redacted != null || element == null) {
                    output.add(redacted);
                }
            }
            return output;
        }
        return value;
    }
}
