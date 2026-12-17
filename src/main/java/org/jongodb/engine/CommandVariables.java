package org.jongodb.engine;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import org.bson.Document;

/** Variables a command brings along: its {@code let} option and the {@code c} constants of a pipeline update. */
public final class CommandVariables {
    private CommandVariables() {}

    /**
     * Runs a command with its {@code let} variables in scope and one value of {@code $$NOW}. Each variable is
     * evaluated once, without a document, and may use the ones before it.
     */
    public static <T> T withLet(final Document let, final Supplier<T> command) {
        final boolean openedNow = AggregationExpressions.openCommandNow();
        try {
            final Map<String, Object> variables = new LinkedHashMap<>();
            for (final Map.Entry<String, Object> entry : let.entrySet()) {
                final String name = AggregationExpressions.requireVariableName(entry.getKey(), "let");
                if (readsDocument(entry.getValue())) {
                    throw new IllegalArgumentException("Command let Expression tried to access a field, but this is not"
                            + " allowed because Command let expressions run before the query examines any documents.");
                }
                variables.put(name, AggregationExpressions.withVariables(
                        variables, () -> AggregationExpressions.evaluate(new Document(), entry.getValue())));
            }
            return AggregationExpressions.withVariables(variables, command);
        } finally {
            AggregationExpressions.closeCommandNow(openedNow);
        }
    }

    /** Binds update constants, which are plain values and never evaluated. */
    public static <T> T withConstants(final Document constants, final Supplier<T> update) {
        constants.keySet().forEach(name -> AggregationExpressions.requireVariableName(name, "constants"));
        return AggregationExpressions.withVariables(constants, update);
    }

    private static boolean readsDocument(final Object expression) {
        return AggregationPipeline.containsReference(
                expression,
                path -> !path.startsWith("$$")
                        || path.matches("\\$\\$(ROOT|CURRENT)(\\..*)?"));
    }
}
