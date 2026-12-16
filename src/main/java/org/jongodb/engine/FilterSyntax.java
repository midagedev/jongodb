package org.jongodb.engine;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.bson.BsonRegularExpression;
import org.bson.Document;

/**
 * Parse-time check of a filter. {@link QueryMatcher} interprets filters document by document and only reports what it
 * cannot evaluate when it gets there, so a malformed or unsupported filter is rejected here, before any document is
 * read: with the server's error when the server refuses it too, as an unsupported feature otherwise.
 */
final class FilterSyntax {
    private static final Set<String> UNSUPPORTED_FIELD_OPERATORS = Set.of(
            "$geoIntersects", "$geoNear", "$geoWithin", "$maxDistance", "$minDistance", "$near", "$nearSphere", "$within");

    /** A validator is stored, so it is also checked for what only evaluation would report. */
    private final boolean validator;

    private FilterSyntax(final boolean validator) {
        this.validator = validator;
    }

    static void requireValid(final Document filter) {
        new FilterSyntax(false).requireSupported(filter, false);
    }

    static void requireValidValidator(final Document filter) {
        new FilterSyntax(true).requireSupported(filter, false);
    }

    private void requireSupported(final Document filter, final boolean element) {
        for (final Map.Entry<String, Object> entry : filter.entrySet()) {
            if (entry.getKey().startsWith("$")) {
                requireSupportedTopLevel(entry.getKey(), entry.getValue(), element);
            } else {
                requireSupportedPredicate(entry.getKey(), entry.getValue());
            }
        }
    }

    /** {@code element} is true for criteria that {@code $elemMatch} applies to an array element. */
    private void requireSupportedTopLevel(
            final String operator, final Object operand, final boolean element) {
        if (element && "$expr".equals(operator)) {
            throw InvalidQueryException.badValue("$expr can only be applied to the top-level document");
        }
        switch (operator) {
            case "$comment", "$alwaysTrue", "$alwaysFalse" -> {}
            case "$and", "$or", "$nor" -> {
                if (!(operand instanceof List<?> clauses)) {
                    throw InvalidQueryException.badValue(operator + " must be an array");
                }
                if (clauses.isEmpty()) {
                    throw InvalidQueryException.badValue("$and/$or/$nor must be a nonempty array");
                }
                for (final Object clause : clauses) {
                    if (!(clause instanceof Document document)) {
                        throw InvalidQueryException.badValue("$or/$and/$nor entries need to be full objects");
                    }
                    requireSupported(document, element);
                }
            }
            case "$jsonSchema" -> JsonSchema.parse(operand);
            case "$expr" -> {
                if (validator) {
                    requireSupportedExpression(operand, true);
                }
            }
            case "$where", "$text" -> {
                if (validator || element) {
                    throw InvalidQueryException.badValue(operator + " is not allowed in this context");
                }
                throw unsupported("query.top_level_operator." + operator, operator);
            }
            case "$sampleRate" -> {
                if (validator) {
                    throw randomNotAllowed();
                }
                throw unsupported("query.top_level_operator." + operator, operator);
            }
            case "$not" -> throw InvalidQueryException.badValue("unknown top level operator: $not. If you are trying"
                    + " to negate an entire expression, use $nor.");
            default -> throw InvalidQueryException.badValue("unknown top level operator: " + operator
                    + ". If you have a field name that starts with a '$' symbol, consider using $getField or $setField.");
        }
    }

    private void requireSupportedPredicate(final String path, final Object expected) {
        if (expected instanceof BsonRegularExpression regex) {
            compilePattern(regex.getPattern(), regex.getOptions());
        } else if (QueryMatcher.isOperatorDocument(expected)) {
            requireSupportedOperators(path, (Map<?, ?>) expected);
        }
    }

    private void requireSupportedOperators(final String path, final Map<?, ?> operators) {
        for (final Map.Entry<?, ?> entry : operators.entrySet()) {
            final String operator = (String) entry.getKey();
            final Object operand = entry.getValue();
            switch (operator) {
                case "$ne" -> {
                    if (operand instanceof BsonRegularExpression) {
                        throw InvalidQueryException.badValue("Can't have regex as arg to $ne.");
                    }
                }
                case "$gt", "$gte", "$lt", "$lte" -> {
                    if (operand instanceof BsonRegularExpression) {
                        throw InvalidQueryException.badValue(
                                "Can't have RegEx as arg to predicate over field '" + path + "'.");
                    }
                }
                case "$in", "$nin" -> requireMembers(operator, operand);
                case "$all" -> requireAllOperand(path, operand);
                case "$eq", "$exists" -> {}
                case "$type" -> requireTypes(path, operand);
                case "$size" -> {
                    try {
                        requireNonNegativeInteger("$size", operand);
                    } catch (final InvalidQueryException exception) {
                        throw InvalidQueryException.badValue("Failed to parse $size. " + exception.getMessage());
                    }
                }
                case "$mod" -> requireModulo(operand);
                case "$bitsAllSet", "$bitsAnySet", "$bitsAllClear", "$bitsAnyClear" -> requireBitMask(path, operator, operand);
                case "$regex" -> requireRegex(operand, operators.get("$options"));
                case "$options" -> {
                    if (!operators.containsKey("$regex")) {
                        throw InvalidQueryException.badValue("$options needs a $regex");
                    }
                }
                case "$elemMatch" -> requireElemMatch(path, operand);
                case "$not" -> requireNegation(path, operand);
                default -> {
                    if (UNSUPPORTED_FIELD_OPERATORS.contains(operator)) {
                        throw unsupported("query.field_operator." + operator, operator);
                    }
                    throw InvalidQueryException.badValue("unknown operator: " + operator);
                }
            }
        }
    }

    private static void requireMembers(final String operator, final Object operand) {
        if (!(operand instanceof List<?> members)) {
            throw InvalidQueryException.badValue(operator + " needs an array");
        }
        for (final Object member : members) {
            if (QueryMatcher.isOperatorDocument(member)) {
                throw InvalidQueryException.badValue("cannot nest $ under " + operator);
            }
            if (member instanceof BsonRegularExpression regex) {
                compilePattern(regex.getPattern(), regex.getOptions());
            }
        }
    }

    private void requireAllOperand(final String path, final Object operand) {
        if (!(operand instanceof List<?> required)) {
            throw InvalidQueryException.badValue("$all needs an array");
        }
        boolean elemMatch = false;
        boolean plain = false;
        for (final Object item : required) {
            if (QueryMatcher.isOperatorDocument(item)) {
                final Map<?, ?> operators = (Map<?, ?>) item;
                if (!operators.containsKey("$elemMatch")) {
                    throw InvalidQueryException.badValue("no $ expressions in $all");
                }
                elemMatch = true;
                requireSupportedOperators(path, operators);
            } else {
                plain = true;
                requireSupportedPredicate(path, item);
            }
        }
        if (elemMatch && plain) {
            throw InvalidQueryException.badValue("$all/$elemMatch has to be consistent");
        }
    }

    private static void requireTypes(final String path, final Object operand) {
        final List<?> types = operand instanceof List<?> list ? list : java.util.Collections.singletonList(operand);
        if (types.isEmpty()) {
            throw InvalidQueryException.failedToParse(path + " must match at least one type");
        }
        for (final Object type : types) {
            if (type instanceof String alias) {
                if (!BsonTypeNames.isAlias(alias)) {
                    throw InvalidQueryException.badValue("Unknown type name alias: " + alias);
                }
            } else if (type instanceof Number code) {
                if (code.doubleValue() != code.intValue() || !BsonTypeNames.isCode(code.intValue())) {
                    throw InvalidQueryException.badValue("Invalid numerical type code: " + code);
                }
            } else {
                throw InvalidQueryException.typeMismatch("type must be represented as a number or a string");
            }
        }
    }

    private static void requireModulo(final Object operand) {
        if (!(operand instanceof List<?> parts)) {
            throw InvalidQueryException.badValue("malformed mod, needs to be an array");
        }
        if (parts.size() != 2) {
            throw InvalidQueryException.badValue(
                    "malformed mod, " + (parts.size() < 2 ? "not enough" : "too many") + " elements");
        }
        if (!(parts.get(0) instanceof Number divisor)) {
            throw InvalidQueryException.badValue("malformed mod, divisor not a number");
        }
        if (!(parts.get(1) instanceof Number)) {
            throw InvalidQueryException.badValue("malformed mod, remainder not a number");
        }
        if (divisor.longValue() == 0) {
            throw InvalidQueryException.badValue("divisor cannot be 0");
        }
    }

    private static void requireBitMask(final String path, final String operator, final Object operand) {
        if (operand instanceof Number) {
            requireNonNegativeInteger(operator, operand);
        } else if (operand instanceof List<?> positions) {
            for (final Object position : positions) {
                try {
                    requireNonNegativeInteger("bit position", position);
                } catch (final InvalidQueryException exception) {
                    throw InvalidQueryException.badValue("Failed to parse bit position. " + exception.getMessage());
                }
            }
        } else if (!(operand instanceof org.bson.types.Binary)) {
            throw InvalidQueryException.badValue(path + " takes an Array, a number, or a BinData but received: "
                    + operator + ": " + literal(operand));
        }
    }

    private static void requireRegex(final Object operand, final Object options) {
        if (options != null && !(options instanceof String)) {
            throw InvalidQueryException.badValue("$options has to be a string");
        }
        if (operand instanceof BsonRegularExpression regex) {
            compilePattern(regex.getPattern(), options == null ? regex.getOptions() : (String) options);
        } else if (operand instanceof String expression) {
            compilePattern(expression, options == null ? "" : (String) options);
        } else {
            throw InvalidQueryException.badValue("$regex has to be a string");
        }
    }

    private void requireElemMatch(final String path, final Object operand) {
        if (!(operand instanceof Document criteria)) {
            throw InvalidQueryException.badValue("$elemMatch needs an Object");
        }
        if (QueryMatcher.isValueCriteria(criteria)) {
            requireSupportedOperators(path, criteria);
        } else {
            requireSupported(criteria, true);
        }
    }

    private void requireNegation(final String path, final Object operand) {
        if (operand instanceof BsonRegularExpression regex) {
            compilePattern(regex.getPattern(), regex.getOptions());
        } else if (!(operand instanceof Map<?, ?> operators)) {
            throw InvalidQueryException.badValue("$not needs a regex or a document");
        } else if (operators.isEmpty()) {
            throw InvalidQueryException.badValue("$not cannot be empty");
        } else {
            requireSupportedOperators(path, operators);
        }
    }

    /**
     * The evaluator has no parser of its own, so each operator is run once against an empty document, nested ones
     * separately because an enclosing {@code $cond} or {@code $and} may skip them. Only the missing operator counts;
     * failures caused by the empty document are expected.
     */
    private static void requireSupportedExpression(final Object expression, final boolean root) {
        if (expression instanceof List<?> items) {
            items.forEach(item -> requireSupportedExpression(item, false));
        } else if (expression instanceof Map<?, ?> fields && !fields.containsKey("$literal")) {
            for (final Map.Entry<?, ?> field : fields.entrySet()) {
                final String name = (String) field.getKey();
                if (name.startsWith("$") && fields.size() > 1) {
                    throw InvalidQueryException.location(
                            15983, "An object representing an expression must have exactly one field: " + literal(fields));
                }
                if ("$rand".equals(name)) {
                    throw randomNotAllowed();
                }
                requireSupportedExpression(field.getValue(), false);
            }
        }
        if (root || QueryMatcher.isOperatorDocument(expression)) {
            probe(expression, root);
        }
    }

    private static void probe(final Object expression, final boolean root) {
        try {
            AggregationExpressions.evaluate(new Document(), expression);
        } catch (final UnsupportedFeatureException exception) {
            throw exception;
        } catch (final RuntimeException exception) {
            final String message = String.valueOf(exception.getMessage());
            // Nested operators may legitimately refer to variables bound by an enclosing $let or $map.
            if (root && message.startsWith("Use of undefined variable")) {
                throw InvalidQueryException.location(17276, message);
            }
            if (message.contains(" requires exactly ") && message.endsWith(" arguments")) {
                throw InvalidQueryException.location(16020, message);
            }
        }
    }

    static Pattern compilePattern(final String expression, final String options) {
        final int flags;
        try {
            flags = QueryMatcher.parseRegexFlags(options);
        } catch (final IllegalArgumentException exception) {
            throw InvalidQueryException.location(51108, " invalid flag in regex options: " + options);
        }
        if (expression.contains("[:")) {
            // Java reads a POSIX class such as [[:alpha:]] as a plain set of characters.
            throw unsupported("query.regex.posix_class", "POSIX character class in a regular expression");
        }
        try {
            return Pattern.compile(expression, flags);
        } catch (final PatternSyntaxException exception) {
            throw InvalidQueryException.location(
                    51091, "Regular expression is invalid: " + exception.getDescription());
        }
    }

    static Pattern compilePropertyPattern(final String expression) {
        try {
            return compilePattern(expression, "");
        } catch (final InvalidQueryException exception) {
            throw InvalidQueryException.badValue(exception.getMessage());
        }
    }

    static long requireNonNegativeInteger(final String keyword, final Object operand) {
        final String location = keyword + ": " + literal(operand);
        if (!(operand instanceof Number number)) {
            throw InvalidQueryException.failedToParse("Expected a number in: " + location);
        }
        if (!BsonNumbers.isFinite(number)) {
            throw InvalidQueryException.failedToParse("Expected an integer: " + location);
        }
        final java.math.BigDecimal exact = BsonNumbers.toBigDecimal(number);
        if (exact.stripTrailingZeros().scale() > 0) {
            throw InvalidQueryException.failedToParse("Expected an integer: " + location);
        }
        if (exact.signum() < 0) {
            throw InvalidQueryException.failedToParse("Expected a non-negative number in: " + location);
        }
        if (exact.compareTo(java.math.BigDecimal.valueOf(Long.MAX_VALUE)) > 0) {
            throw InvalidQueryException.failedToParse("Cannot represent as a 64-bit integer: " + location);
        }
        return exact.longValue();
    }

    private static String literal(final Object value) {
        if (value instanceof Document document) {
            return document.toJson();
        }
        return value instanceof String text ? '"' + text + '"' : String.valueOf(value);
    }

    private static InvalidQueryException randomNotAllowed() {
        return InvalidQueryException.location(3040500, "$rand not allowed inside collection validators");
    }

    private static UnsupportedFeatureException unsupported(final String feature, final String description) {
        return new UnsupportedFeatureException(feature, description + " is not supported");
    }
}
