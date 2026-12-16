package org.jongodb.engine;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.bson.Document;

/**
 * The server's {@code $jsonSchema} dialect: JSON Schema draft 4 plus {@code bsonType}. Parsing rejects every
 * keyword that {@link #matches} would not evaluate, so a schema is never partially enforced.
 */
final class JsonSchema {
    private static final Set<String> KEYWORDS = Set.of(
            "additionalItems", "additionalProperties", "allOf", "anyOf", "bsonType", "dependencies", "description",
            "enum", "exclusiveMaximum", "exclusiveMinimum", "items", "maxItems", "maxLength", "maxProperties",
            "maximum", "minItems", "minLength", "minProperties", "minimum", "multipleOf", "not", "oneOf", "pattern",
            "patternProperties", "properties", "required", "title", "type", "uniqueItems");
    private static final Set<String> KEYWORDS_REJECTED_BY_SERVER =
            Set.of("$ref", "$schema", "default", "definitions", "format", "id");
    private static final Map<String, String> JSON_TYPES = Map.of(
            "array", "array",
            "boolean", "bool",
            "null", "null",
            "number", BsonTypeNames.NUMBER,
            "object", "object",
            "string", "string");

    private final List<Rule> rules = new ArrayList<>();
    private Map<String, JsonSchema> properties = Map.of();
    private List<String> required = List.of();

    /** One keyword; {@code specifiedAs} is its operand, or null when the keyword holds nested schemas. */
    private record Rule(String keyword, Object specifiedAs, Predicate<Object> test) {}

    private JsonSchema() {}

    static JsonSchema parse(final Object rawSchema) {
        if (!(rawSchema instanceof Map<?, ?> schema)) {
            throw InvalidQueryException.typeMismatch("$jsonSchema must be an object");
        }
        return parse(schema);
    }

    private static JsonSchema parse(final Map<?, ?> schema) {
        for (final Object key : schema.keySet()) {
            requireKnownKeyword(String.valueOf(key));
        }
        final JsonSchema parsed = new JsonSchema();
        parsed.addTypeRules(schema);
        parsed.addNumberRules(schema);
        parsed.addStringRules(schema);
        parsed.addArrayRules(schema);
        parsed.addObjectRules(schema);
        parsed.addLogicalRules(schema);
        requireString(schema, "title");
        requireString(schema, "description");
        return parsed;
    }

    boolean matches(final Object value) {
        for (final Rule rule : rules) {
            if (!rule.test().test(value)) {
                return false;
            }
        }
        return true;
    }

    /** The server's {@code schemaRulesNotSatisfied} list, without reasons and without trees below array keywords. */
    List<Document> describeFailures(final Object value) {
        final List<Document> failures = new ArrayList<>();
        for (final Rule rule : rules) {
            if (rule.test().test(value)) {
                continue;
            }
            final Document failure = new Document("operatorName", rule.keyword());
            if (rule.specifiedAs() != null) {
                failure.append("specifiedAs", new Document(rule.keyword(), DocumentCopies.copyAny(rule.specifiedAs())));
            }
            if ("required".equals(rule.keyword())) {
                failure.append(
                        "missingProperties",
                        required.stream().filter(name -> !((Map<?, ?>) value).containsKey(name)).sorted().toList());
            }
            if ("properties".equals(rule.keyword())) {
                final List<Document> unsatisfied = new ArrayList<>();
                properties.forEach((name, schema) -> {
                    final Map<?, ?> object = (Map<?, ?>) value;
                    if (object.containsKey(name) && !schema.matches(object.get(name))) {
                        unsatisfied.add(new Document("propertyName", name)
                                .append("details", schema.describeFailures(object.get(name))));
                    }
                });
                failure.append("propertiesNotSatisfied", unsatisfied);
            }
            failures.add(failure);
        }
        return failures;
    }

    private static void requireKnownKeyword(final String keyword) {
        if (KEYWORDS.contains(keyword)) {
            return;
        }
        if (KEYWORDS_REJECTED_BY_SERVER.contains(keyword)) {
            throw InvalidQueryException.failedToParse(
                    "$jsonSchema keyword '" + keyword + "' is not currently supported");
        }
        if ("encrypt".equals(keyword) || "encryptMetadata".equals(keyword)) {
            throw new UnsupportedFeatureException(
                    "query.jsonSchema." + keyword, "unsupported $jsonSchema keyword: " + keyword);
        }
        throw InvalidQueryException.failedToParse("Unknown $jsonSchema keyword: " + keyword);
    }

    private void addTypeRules(final Map<?, ?> schema) {
        if (schema.containsKey("type") && schema.containsKey("bsonType")) {
            throw InvalidQueryException.failedToParse(
                    "Cannot specify both $jsonSchema keywords 'type' and 'bsonType'");
        }
        for (final String keyword : List.of("type", "bsonType")) {
            if (!schema.containsKey(keyword)) {
                continue;
            }
            final Object operand = schema.get(keyword);
            final List<String> aliases = new ArrayList<>();
            for (final String name : typeNames(keyword, operand)) {
                if ("type".equals(keyword) && "integer".equals(name)) {
                    throw InvalidQueryException.failedToParse(
                            "$jsonSchema type 'integer' is not currently supported.");
                }
                final String alias = "type".equals(keyword) ? JSON_TYPES.get(name) : name;
                if (alias == null || !BsonTypeNames.isAlias(alias)) {
                    throw InvalidQueryException.badValue("Unknown type name alias: " + name);
                }
                if (aliases.contains(alias)) {
                    throw InvalidQueryException.failedToParse(
                            "$jsonSchema keyword '" + keyword + "' has duplicate value: " + name);
                }
                aliases.add(alias);
            }
            rules.add(new Rule(keyword, operand, value -> {
                for (final String alias : aliases) {
                    if (BsonTypeNames.matches(value, alias)) {
                        return true;
                    }
                }
                return false;
            }));
        }
        if (schema.containsKey("enum")) {
            final List<?> allowed = requireNonEmptyArray(schema, "enum");
            if (!unique(allowed)) {
                throw InvalidQueryException.failedToParse(
                        "$jsonSchema keyword 'enum' array cannot contain duplicate values.");
            }
            rules.add(new Rule("enum", allowed, value -> {
                for (final Object candidate : allowed) {
                    if (equal(value, candidate)) {
                        return true;
                    }
                }
                return false;
            }));
        }
    }

    private static List<String> typeNames(final String keyword, final Object operand) {
        if (operand instanceof String name) {
            return List.of(name);
        }
        if (!(operand instanceof List<?> names)) {
            throw InvalidQueryException.typeMismatch(
                    "$jsonSchema keyword '" + keyword + "' must be either a string or an array of strings");
        }
        if (names.isEmpty()) {
            throw InvalidQueryException.failedToParse(
                    "$jsonSchema keyword '" + keyword + "' must name at least one type");
        }
        final List<String> typed = new ArrayList<>(names.size());
        for (final Object name : names) {
            if (!(name instanceof String text)) {
                throw InvalidQueryException.typeMismatch(
                        "$jsonSchema keyword '" + keyword + "' array elements must be strings");
            }
            typed.add(text);
        }
        return typed;
    }

    private void addNumberRules(final Map<?, ?> schema) {
        addBoundRule(schema, "minimum", "exclusiveMinimum", true);
        addBoundRule(schema, "maximum", "exclusiveMaximum", false);
        final Number divisor = optionalNumber(schema, "multipleOf");
        if (divisor == null) {
            return;
        }
        if (!BsonNumbers.isFinite(divisor) || BsonNumbers.toBigDecimal(divisor).signum() <= 0) {
            throw InvalidQueryException.failedToParse(
                    "$jsonSchema keyword 'multipleOf' must have a positive value");
        }
        // Doubles count as decimals of 15 digits, so 0.3 is a multiple of 0.1.
        final BigDecimal decimalDivisor = BsonNumbers.toBigDecimal(BsonNumbers.toDecimal128(divisor));
        rules.add(new Rule("multipleOf", divisor, value -> {
            if (!(value instanceof Number number)) {
                return true;
            }
            return BsonNumbers.isFinite(number)
                    && BsonNumbers.toBigDecimal(BsonNumbers.toDecimal128(number))
                                    .remainder(decimalDivisor)
                                    .signum()
                            == 0;
        }));
    }

    private void addBoundRule(
            final Map<?, ?> schema, final String keyword, final String exclusiveKeyword, final boolean minimum) {
        final Number bound = optionalNumber(schema, keyword);
        final Boolean exclusive = optionalBoolean(schema, exclusiveKeyword);
        if (bound == null) {
            if (exclusive != null) {
                throw InvalidQueryException.failedToParse("$jsonSchema keyword '" + keyword
                        + "' must be a present if " + exclusiveKeyword + " is present");
            }
            return;
        }
        final boolean open = Boolean.TRUE.equals(exclusive);
        rules.add(new Rule(keyword, bound, value -> {
            if (!(value instanceof Number number)) {
                return true;
            }
            if (Double.isNaN(number.doubleValue()) || Double.isNaN(bound.doubleValue())) {
                return !open && Double.isNaN(number.doubleValue()) && Double.isNaN(bound.doubleValue());
            }
            final int compared = minimum
                    ? BsonNumbers.compare(number, bound)
                    : BsonNumbers.compare(bound, number);
            return open ? compared > 0 : compared >= 0;
        }));
    }

    private void addStringRules(final Map<?, ?> schema) {
        addSizeRule(schema, "minLength", true, value ->
                value instanceof String text ? text.codePointCount(0, text.length()) : null);
        addSizeRule(schema, "maxLength", false, value ->
                value instanceof String text ? text.codePointCount(0, text.length()) : null);
        final String expression = requireString(schema, "pattern");
        if (expression != null) {
            final Pattern pattern = FilterSyntax.compilePattern(expression, "");
            rules.add(new Rule("pattern", expression, value ->
                    !(value instanceof String text) || pattern.matcher(text).find()));
        }
    }

    private void addArrayRules(final Map<?, ?> schema) {
        addSizeRule(schema, "minItems", true, value -> value instanceof List<?> list ? list.size() : null);
        addSizeRule(schema, "maxItems", false, value -> value instanceof List<?> list ? list.size() : null);
        final Boolean uniqueItems = optionalBoolean(schema, "uniqueItems");
        if (Boolean.TRUE.equals(uniqueItems)) {
            rules.add(new Rule("uniqueItems", true, value -> !(value instanceof List<?> list) || unique(list)));
        }

        // additionalItems only restricts the elements after a positional items array.
        final Predicate<Object> additional = additionalItems(schema);
        if (!schema.containsKey("items")) {
            return;
        }
        final Object items = schema.get("items");
        if (items instanceof Map<?, ?> itemSchema) {
            final JsonSchema every = parse(itemSchema);
            rules.add(new Rule("items", null, value ->
                    !(value instanceof List<?> list) || list.stream().allMatch(every::matches)));
            return;
        }
        if (!(items instanceof List<?> rawPositional)) {
            throw InvalidQueryException.typeMismatch("$jsonSchema keyword 'items' must be an array or an object, not "
                    + BsonTypeNames.nameOf(items));
        }
        final List<JsonSchema> positional = new ArrayList<>(rawPositional.size());
        for (final Object item : rawPositional) {
            if (!(item instanceof Map<?, ?> itemSchema)) {
                throw InvalidQueryException.typeMismatch("$jsonSchema keyword 'items' requires that each element of the"
                        + " array is an object, but found a " + BsonTypeNames.nameOf(item));
            }
            positional.add(parse(itemSchema));
        }
        rules.add(new Rule("items", null, value -> {
            if (!(value instanceof List<?> list)) {
                return true;
            }
            for (int index = 0; index < Math.min(list.size(), positional.size()); index++) {
                if (!positional.get(index).matches(list.get(index))) {
                    return false;
                }
            }
            return true;
        }));
        if (additional != null) {
            rules.add(new Rule("additionalItems", null, value -> !(value instanceof List<?> list)
                    || list.stream().skip(positional.size()).allMatch(additional)));
        }
    }

    private static Predicate<Object> additionalItems(final Map<?, ?> schema) {
        if (!schema.containsKey("additionalItems")) {
            return null;
        }
        final Object operand = schema.get("additionalItems");
        if (operand instanceof Boolean allowed) {
            return ignored -> allowed;
        }
        if (operand instanceof Map<?, ?> itemSchema) {
            return parse(itemSchema)::matches;
        }
        throw InvalidQueryException.typeMismatch("$jsonSchema keyword 'additionalItems' must be either an object or a"
                + " boolean, but got a " + BsonTypeNames.nameOf(operand));
    }

    private void addObjectRules(final Map<?, ?> schema) {
        if (schema.containsKey("properties")) {
            properties = nestedSchemas(
                    requireObject(schema, "properties"),
                    name -> "Nested schema for $jsonSchema property '" + name + "' must be an object");
            rules.add(new Rule("properties", null, value -> {
                if (!(value instanceof Map<?, ?> object)) {
                    return true;
                }
                for (final Map.Entry<String, JsonSchema> property : properties.entrySet()) {
                    if (object.containsKey(property.getKey())
                            && !property.getValue().matches(object.get(property.getKey()))) {
                        return false;
                    }
                }
                return true;
            }));
        }
        if (schema.containsKey("required")) {
            required = requireUniqueStrings(schema, "required");
            rules.add(new Rule("required", required, value ->
                    !(value instanceof Map<?, ?> object) || object.keySet().containsAll(required)));
        }
        addSizeRule(schema, "minProperties", true, value -> value instanceof Map<?, ?> object ? object.size() : null);
        addSizeRule(schema, "maxProperties", false, value -> value instanceof Map<?, ?> object ? object.size() : null);
        addPatternAndAdditionalPropertiesRules(schema);
        addDependenciesRules(schema);
    }

    private void addPatternAndAdditionalPropertiesRules(final Map<?, ?> schema) {
        final Map<Pattern, JsonSchema> byPattern = new LinkedHashMap<>();
        if (schema.containsKey("patternProperties")) {
            nestedSchemas(
                            requireObject(schema, "patternProperties"),
                            name -> "$jsonSchema keyword 'patternProperties' has property '" + name
                                    + "' which is not an object")
                    .forEach((expression, nested) ->
                            byPattern.put(FilterSyntax.compilePropertyPattern(expression), nested));
            rules.add(new Rule("patternProperties", null, value -> {
                if (!(value instanceof Map<?, ?> object)) {
                    return true;
                }
                for (final Map.Entry<?, ?> entry : object.entrySet()) {
                    for (final Map.Entry<Pattern, JsonSchema> pattern : byPattern.entrySet()) {
                        if (pattern.getKey().matcher((String) entry.getKey()).find()
                                && !pattern.getValue().matches(entry.getValue())) {
                            return false;
                        }
                    }
                }
                return true;
            }));
        }
        if (!schema.containsKey("additionalProperties")) {
            return;
        }
        final Object operand = schema.get("additionalProperties");
        final Predicate<Object> additional;
        if (operand instanceof Boolean allowed) {
            additional = ignored -> allowed;
        } else if (operand instanceof Map<?, ?> nested) {
            additional = parse(nested)::matches;
        } else {
            throw InvalidQueryException.typeMismatch(
                    "$jsonSchema keyword 'additionalProperties' must be an object or a boolean");
        }
        rules.add(new Rule("additionalProperties", null, value -> {
            if (!(value instanceof Map<?, ?> object)) {
                return true;
            }
            for (final Map.Entry<?, ?> entry : object.entrySet()) {
                final String name = (String) entry.getKey();
                if (!properties.containsKey(name)
                        && byPattern.keySet().stream().noneMatch(pattern -> pattern.matcher(name).find())
                        && !additional.test(entry.getValue())) {
                    return false;
                }
            }
            return true;
        }));
    }

    private void addDependenciesRules(final Map<?, ?> schema) {
        if (!schema.containsKey("dependencies")) {
            return;
        }
        final Map<String, Predicate<Map<?, ?>>> dependencies = new LinkedHashMap<>();
        for (final Map.Entry<?, ?> entry : requireObject(schema, "dependencies").entrySet()) {
            final String name = (String) entry.getKey();
            if (entry.getValue() instanceof Map<?, ?> nested) {
                dependencies.put(name, parse(nested)::matches);
            } else if (entry.getValue() instanceof List<?> rawNames) {
                final Set<String> names = dependentNames(name, rawNames);
                dependencies.put(name, object -> object.keySet().containsAll(names));
            } else {
                throw InvalidQueryException.typeMismatch("property '" + name
                        + "' in $jsonSchema keyword 'dependencies' must be either an object or an array");
            }
        }
        rules.add(new Rule("dependencies", null, value -> {
            if (!(value instanceof Map<?, ?> object)) {
                return true;
            }
            for (final Map.Entry<String, Predicate<Map<?, ?>>> dependency : dependencies.entrySet()) {
                if (object.containsKey(dependency.getKey()) && !dependency.getValue().test(object)) {
                    return false;
                }
            }
            return true;
        }));
    }

    private static Set<String> dependentNames(final String name, final List<?> rawNames) {
        if (rawNames.isEmpty()) {
            throw InvalidQueryException.failedToParse(
                    "property '" + name + "' in $jsonSchema keyword 'dependencies' cannot be an empty array");
        }
        final Set<String> names = new HashSet<>();
        for (final Object rawName : rawNames) {
            if (!(rawName instanceof String text)) {
                throw InvalidQueryException.typeMismatch("array '" + name + "' in $jsonSchema keyword 'dependencies'"
                        + " can only contain strings, but found element of type: " + BsonTypeNames.nameOf(rawName));
            }
            if (!names.add(text)) {
                throw InvalidQueryException.failedToParse("array '" + name
                        + "' in $jsonSchema keyword 'dependencies' contains duplicate element: " + text);
            }
        }
        return names;
    }

    private void addLogicalRules(final Map<?, ?> schema) {
        for (final String keyword : List.of("allOf", "anyOf", "oneOf")) {
            if (!schema.containsKey(keyword)) {
                continue;
            }
            if (!(schema.get(keyword) instanceof List<?> rawBranches)) {
                throw InvalidQueryException.typeMismatch("$jsonSchema keyword '" + keyword + "' must be an array");
            }
            if (rawBranches.isEmpty()) {
                throw InvalidQueryException.badValue(
                        "$jsonSchema keyword '" + keyword + "' must be a non-empty array");
            }
            final List<JsonSchema> branches = new ArrayList<>(rawBranches.size());
            for (final Object rawBranch : rawBranches) {
                if (!(rawBranch instanceof Map<?, ?> branch)) {
                    throw InvalidQueryException.typeMismatch("$jsonSchema keyword '" + keyword
                            + "' must be an array of objects, but found an element of type "
                            + BsonTypeNames.nameOf(rawBranch));
                }
                branches.add(parse(branch));
            }
            rules.add(new Rule(keyword, null, value -> {
                final long satisfied = branches.stream().filter(branch -> branch.matches(value)).count();
                return switch (keyword) {
                    case "allOf" -> satisfied == branches.size();
                    case "anyOf" -> satisfied > 0;
                    default -> satisfied == 1;
                };
            }));
        }
        if (schema.containsKey("not")) {
            if (!(schema.get("not") instanceof Map<?, ?> nested)) {
                throw InvalidQueryException.typeMismatch("$jsonSchema keyword 'not' must be an object, but found an"
                        + " element of type " + BsonTypeNames.nameOf(schema.get("not")));
            }
            final JsonSchema negated = parse(nested);
            rules.add(new Rule("not", null, value -> !negated.matches(value)));
        }
    }

    private interface Size {
        /** Returns null when the keyword does not apply to the value's type. */
        Integer of(Object value);
    }

    private void addSizeRule(final Map<?, ?> schema, final String keyword, final boolean minimum, final Size size) {
        if (!schema.containsKey(keyword)) {
            return;
        }
        final Object operand = schema.get(keyword);
        final long limit = FilterSyntax.requireNonNegativeInteger(keyword, operand);
        rules.add(new Rule(keyword, operand, value -> {
            final Integer actual = size.of(value);
            return actual == null || (minimum ? actual >= limit : actual <= limit);
        }));
    }

    private static Map<String, JsonSchema> nestedSchemas(
            final Map<?, ?> operand, final java.util.function.UnaryOperator<String> notAnObjectMessage) {
        final Map<String, JsonSchema> nested = new LinkedHashMap<>();
        for (final Map.Entry<?, ?> entry : operand.entrySet()) {
            final String name = (String) entry.getKey();
            if (!(entry.getValue() instanceof Map<?, ?> schema)) {
                throw InvalidQueryException.typeMismatch(notAnObjectMessage.apply(name));
            }
            nested.put(name, parse(schema));
        }
        return nested;
    }

    private static Map<?, ?> requireObject(final Map<?, ?> schema, final String keyword) {
        if (schema.get(keyword) instanceof Map<?, ?> object) {
            return object;
        }
        throw InvalidQueryException.typeMismatch("$jsonSchema keyword '" + keyword + "' must be an object");
    }

    private static List<?> requireNonEmptyArray(final Map<?, ?> schema, final String keyword) {
        if (!(schema.get(keyword) instanceof List<?> array)) {
            throw InvalidQueryException.typeMismatch("$jsonSchema keyword '" + keyword
                    + "' must be an array, but found an element of type " + BsonTypeNames.nameOf(schema.get(keyword)));
        }
        if (array.isEmpty()) {
            throw InvalidQueryException.failedToParse(
                    "$jsonSchema keyword '" + keyword + "' cannot be an empty array");
        }
        return array;
    }

    private static List<String> requireUniqueStrings(final Map<?, ?> schema, final String keyword) {
        final List<String> names = new ArrayList<>();
        for (final Object element : requireNonEmptyArray(schema, keyword)) {
            if (!(element instanceof String name)) {
                throw InvalidQueryException.typeMismatch("$jsonSchema keyword '" + keyword
                        + "' must be an array of strings, but found an element of type: "
                        + BsonTypeNames.nameOf(element));
            }
            if (names.contains(name)) {
                throw InvalidQueryException.failedToParse(
                        "$jsonSchema keyword '" + keyword + "' array cannot contain duplicate values");
            }
            names.add(name);
        }
        return names;
    }

    private static Number optionalNumber(final Map<?, ?> schema, final String keyword) {
        if (!schema.containsKey(keyword)) {
            return null;
        }
        if (schema.get(keyword) instanceof Number number) {
            return number;
        }
        throw InvalidQueryException.typeMismatch("$jsonSchema keyword '" + keyword + "' must be a number");
    }

    private static Boolean optionalBoolean(final Map<?, ?> schema, final String keyword) {
        if (!schema.containsKey(keyword)) {
            return null;
        }
        if (schema.get(keyword) instanceof Boolean flag) {
            return flag;
        }
        throw InvalidQueryException.typeMismatch("$jsonSchema keyword '" + keyword + "' must be a boolean");
    }

    private static String requireString(final Map<?, ?> schema, final String keyword) {
        if (!schema.containsKey(keyword)) {
            return null;
        }
        if (schema.get(keyword) instanceof String text) {
            return text;
        }
        final boolean annotation = "title".equals(keyword) || "description".equals(keyword);
        throw InvalidQueryException.typeMismatch(
                "$jsonSchema keyword '" + keyword + (annotation ? "' must be of type string" : "' must be a string"));
    }

    private static boolean unique(final List<?> values) {
        for (int left = 0; left < values.size(); left++) {
            for (int right = left + 1; right < values.size(); right++) {
                if (equal(values.get(left), values.get(right))) {
                    return false;
                }
            }
        }
        return true;
    }

    // Schema equality compares numbers by value, ignores field order, and ignores the query collation.
    private static boolean equal(final Object left, final Object right) {
        if (left instanceof Map<?, ?> leftMap && right instanceof Map<?, ?> rightMap) {
            return leftMap.size() == rightMap.size()
                    && leftMap.entrySet().stream()
                            .allMatch(entry -> rightMap.containsKey(entry.getKey())
                                    && equal(entry.getValue(), rightMap.get(entry.getKey())));
        }
        if (left instanceof List<?> leftList && right instanceof List<?> rightList) {
            if (leftList.size() != rightList.size()) {
                return false;
            }
            for (int index = 0; index < leftList.size(); index++) {
                if (!equal(leftList.get(index), rightList.get(index))) {
                    return false;
                }
            }
            return true;
        }
        return MongoValueComparator.equals(left, right);
    }
}
