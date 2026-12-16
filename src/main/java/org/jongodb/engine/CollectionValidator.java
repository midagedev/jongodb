package org.jongodb.engine;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;

/** Checks documents against a collection validator and describes failures the way the server's errInfo does. */
final class CollectionValidator {
    private CollectionValidator() {}

    /** An {@code $expr} that cannot be evaluated for a document fails validation instead of failing the command. */
    static boolean accepts(final Document validator, final Document document) {
        try {
            return QueryMatcher.matches(document, validator, CollationSupport.Config.simple());
        } catch (final UnsupportedFeatureException exception) {
            throw exception;
        } catch (final RuntimeException exception) {
            return false;
        }
    }

    static DocumentValidationException failure(final Document validator, final Document document) {
        return new DocumentValidationException(new Document("failingDocumentId", DocumentCopies.copyAny(document.get("_id")))
                .append("details", describe(validator, document)));
    }

    private static Document describe(final Document filter, final Document document) {
        final List<Document> predicates = predicates(filter);
        if (predicates.size() != 1) {
            return describeClauses("$and", predicates, document);
        }
        final Document predicate = predicates.get(0);
        final String key = predicate.keySet().iterator().next();
        final Object operand = predicate.get(key);
        switch (key) {
            case "$and", "$or" -> {
                return describeClauses(key, documents(operand), document);
            }
            case "$nor" -> {
                return new Document("operatorName", key);
            }
            case "$jsonSchema" -> {
                return new Document("operatorName", key)
                        .append("schemaRulesNotSatisfied", JsonSchema.parse(operand).describeFailures(document));
            }
            case "$expr" -> {
                final Document details = new Document("operatorName", key).append("specifiedAs", predicate);
                try {
                    QueryMatcher.matches(document, predicate, CollationSupport.Config.simple());
                    return details.append("reason", "expression did not match");
                } catch (final RuntimeException exception) {
                    return details.append("reason", "failed to evaluate aggregation expression")
                            .append("details", new Document("errmsg", String.valueOf(exception.getMessage())));
                }
            }
            default -> {
                final String operator = operatorOf(operand);
                final Document details = new Document("operatorName", operator);
                return "$not".equals(operator) ? details : details.append("specifiedAs", predicate);
            }
        }
    }

    private static Document describeClauses(
            final String operator, final List<Document> clauses, final Document document) {
        final List<Document> failed = new ArrayList<>();
        for (int index = 0; index < clauses.size(); index++) {
            if (!accepts(clauses.get(index), document)) {
                failed.add(new Document("index", index).append("details", describe(clauses.get(index), document)));
            }
        }
        return new Document("operatorName", operator).append("clausesNotSatisfied", failed);
    }

    /** Splits a filter into single-predicate filters, the clauses of the server's implicit {@code $and}. */
    private static List<Document> predicates(final Document filter) {
        final List<Document> predicates = new ArrayList<>();
        for (final Map.Entry<String, Object> entry : filter.entrySet()) {
            final String key = entry.getKey();
            if ("$comment".equals(key)) {
                continue;
            }
            if (key.startsWith("$") || !(entry.getValue() instanceof Document operators) || !isOperator(operators)) {
                predicates.add(new Document(key, DocumentCopies.copyAny(entry.getValue())));
                continue;
            }
            operators.forEach((operator, operand) -> {
                if ("$options".equals(operator)) {
                    return;
                }
                final Document single = new Document(operator, DocumentCopies.copyAny(operand));
                if ("$regex".equals(operator) && operators.containsKey("$options")) {
                    single.append("$options", operators.get("$options"));
                }
                predicates.add(new Document(key, single));
            });
        }
        return predicates;
    }

    private static boolean isOperator(final Document value) {
        return !value.isEmpty() && value.keySet().iterator().next().startsWith("$");
    }

    private static String operatorOf(final Object operand) {
        if (operand instanceof Document operators && isOperator(operators)) {
            return operators.keySet().iterator().next();
        }
        return operand instanceof org.bson.BsonRegularExpression ? "$regex" : "$eq";
    }

    private static List<Document> documents(final Object clauses) {
        final List<Document> documents = new ArrayList<>();
        for (final Object clause : (List<?>) clauses) {
            documents.add((Document) clause);
        }
        return documents;
    }
}
