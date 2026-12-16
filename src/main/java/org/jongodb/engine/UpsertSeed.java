package org.jongodb.engine;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.bson.BsonRegularExpression;
import org.bson.Document;

/** The fields an upsert takes from the equality conditions of its query. */
final class UpsertSeed {
    private UpsertSeed() {}

    /** For operator and pipeline updates: every equality, {@code _id} first, the others in query order. */
    static Document forUpdate(final Document query) {
        final Map<String, Object> equalities = equalities(query);
        for (final String path : equalities.keySet()) {
            for (int dot = path.lastIndexOf('.'); dot > 0; dot = path.lastIndexOf('.', dot - 1)) {
                if (equalities.containsKey(path.substring(0, dot))) {
                    throw UpdateException.notSingleValueField("cannot infer query fields to set, both paths '" + path
                            + "' and '" + path.substring(0, dot) + "' are matched");
                }
            }
        }
        final Document seed = new Document();
        equalities.forEach((path, value) -> {
            if (isId(path)) {
                put(seed, path, value);
            }
        });
        equalities.forEach((path, value) -> {
            if (!isId(path)) {
                put(seed, path, value);
            }
        });
        return seed;
    }

    /** For replacements: only {@code _id}. */
    static Document forReplacement(final Document query) {
        final Document seed = new Document();
        equalities(query, "_id").forEach((path, value) -> {
            if (!"_id".equals(path)) {
                throw UpdateException.notExactValueField(
                        "field at '_id' must be exactly specified, field at sub-path '" + path + "'found");
            }
            seed.put(path, DocumentCopies.copyAny(value));
        });
        return seed;
    }

    static void rejectExpr(final Map<?, ?> query) {
        query.forEach((key, value) -> {
            if ("$expr".equals(key)) {
                throw UpdateException.queryFeatureNotAllowed(
                        "$expr is not allowed in the query predicate for an upsert");
            }
            if (("$and".equals(key) || "$or".equals(key) || "$nor".equals(key)) && value instanceof List<?> clauses) {
                for (final Object clause : clauses) {
                    if (clause instanceof Map<?, ?> clauseMap) {
                        rejectExpr(clauseMap);
                    }
                }
            }
        });
    }

    private static boolean isId(final String path) {
        return path.equals("_id") || path.startsWith("_id.");
    }

    private static void put(final Document seed, final String path, final Object value) {
        // Query paths may hold '$' or empty names that an update path may not, so they are split as they are.
        UpdateTree.Target target = new UpdateTree.Target(seed);
        for (final String segment : path.split("\\.")) {
            target = target.child(segment);
        }
        target.set(DocumentCopies.copyAny(value));
    }

    private static Map<String, Object> equalities(final Document query) {
        return equalities(query, null);
    }

    private static Map<String, Object> equalities(final Document query, final String field) {
        final Map<String, Object> equalities = new LinkedHashMap<>();
        collect(query, field, equalities);
        return equalities;
    }

    private static void collect(final Map<?, ?> query, final String field, final Map<String, Object> equalities) {
        for (final Map.Entry<?, ?> entry : query.entrySet()) {
            final String key = (String) entry.getKey();
            if (("$and".equals(key) || "$or".equals(key)) && entry.getValue() instanceof List<?> clauses) {
                if ("$or".equals(key) && clauses.size() != 1) {
                    continue;
                }
                for (final Object clause : clauses) {
                    if (clause instanceof Map<?, ?> clauseMap) {
                        collect(clauseMap, field, equalities);
                    }
                }
            } else if (!key.startsWith("$")
                    && (field == null || key.equals(field) || key.startsWith(field + "."))) {
                collectCondition(key, entry.getValue(), equalities);
            }
        }
    }

    private static void collectCondition(
            final String path, final Object condition, final Map<String, Object> equalities) {
        if (!(condition instanceof Map<?, ?> operators)
                || operators.isEmpty()
                || !((String) operators.keySet().iterator().next()).startsWith("$")) {
            add(path, condition, equalities);
            return;
        }
        if (operators.containsKey("$eq")) {
            add(path, operators.get("$eq"), equalities);
        }
        if (operators.get("$in") instanceof List<?> values && values.size() == 1) {
            add(path, values.get(0), equalities);
        }
        if (operators.get("$all") instanceof List<?> values) {
            for (final Object value : values) {
                if (!(value instanceof Map<?, ?> criteria && criteria.containsKey("$elemMatch"))) {
                    add(path, value, equalities);
                }
            }
        }
    }

    private static void add(final String path, final Object value, final Map<String, Object> equalities) {
        if (value instanceof BsonRegularExpression || value instanceof Pattern) {
            return;
        }
        if (equalities.containsKey(path)) {
            throw UpdateException.notSingleValueField(
                    "cannot infer query fields to set, path '" + path + "' is matched twice");
        }
        equalities.put(path, value);
    }
}
