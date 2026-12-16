package org.jongodb.engine;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.bson.BsonDbPointer;
import org.bson.BsonRegularExpression;
import org.bson.BsonTimestamp;
import org.bson.BsonUndefined;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWScope;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;

public final class QueryMatcher {
    private static final ThreadLocal<CollationSupport.Config> ACTIVE_COLLATION =
            ThreadLocal.withInitial(CollationSupport.Config::simple);

    private static final Object MISSING = new Object();

    private static final PathResolution NO_VALUES = new PathResolution(List.of(), true);

    private static final Set<String> TOP_LEVEL_OPERATORS = Set.of("$and", "$or", "$nor", "$expr", "$jsonSchema", "$comment");

    private static final Set<String> UNSUPPORTED_FIELD_OPERATORS = Set.of(
            "$geoWithin", "$geoIntersects", "$near", "$nearSphere", "$geoNear", "$within", "$maxDistance", "$minDistance");

    private static final Set<String> DB_REF_FIELDS = Set.of("$ref", "$id", "$db");

    private static final Map<Integer, String> TYPE_ALIASES = Map.ofEntries(
            Map.entry(-1, "minKey"),
            Map.entry(1, "double"),
            Map.entry(2, "string"),
            Map.entry(3, "object"),
            Map.entry(4, "array"),
            Map.entry(5, "binData"),
            Map.entry(6, "undefined"),
            Map.entry(7, "objectId"),
            Map.entry(8, "bool"),
            Map.entry(9, "date"),
            Map.entry(10, "null"),
            Map.entry(11, "regex"),
            Map.entry(12, "dbPointer"),
            Map.entry(13, "javascript"),
            Map.entry(14, "symbol"),
            Map.entry(15, "javascriptWithScope"),
            Map.entry(16, "int"),
            Map.entry(17, "timestamp"),
            Map.entry(18, "long"),
            Map.entry(19, "decimal"),
            Map.entry(127, "maxKey"));

    private QueryMatcher() {}

    /**
     * Rejects a malformed filter before any document is read, so the error does not depend on the data.
     * Operators that only evaluation can check ($expr, $jsonSchema) are left to it.
     */
    public static void validate(final Map<?, ?> filter) {
        for (final Map.Entry<?, ?> entry : filter.entrySet()) {
            final String key = String.valueOf(entry.getKey());
            if (!key.startsWith("$")) {
                validateField(entry.getValue());
                continue;
            }
            switch (key) {
                case "$and", "$or", "$nor" -> toDocumentList(key, entry.getValue()).forEach(QueryMatcher::validate);
                case "$expr", "$jsonSchema", "$comment", "$alwaysTrue", "$alwaysFalse" -> {}
                default -> throw unknownTopLevelOperator(key);
            }
        }
    }

    private static void validateField(final Object expected) {
        if (isRegex(expected)) {
            compileRegex(expected, null);
        }
        if (!isOperatorDocument(expected)) {
            return;
        }
        final Map<?, ?> operators = (Map<?, ?>) expected;
        for (final Map.Entry<?, ?> entry : operators.entrySet()) {
            final Object operand = entry.getValue();
            final String operator = String.valueOf(entry.getKey());
            if (!operator.startsWith("$")) {
                throw new IllegalArgumentException("unknown operator: " + operator);
            }
            switch (operator) {
                case "$in", "$nin", "$all" -> {
                    for (final Object item : asOperandList(operator, operand)) {
                        if ("$all".equals(operator) && item instanceof Map<?, ?> map && map.containsKey("$elemMatch")) {
                            validateField(item);
                        } else if (isOperatorDocument(item)) {
                            throw new IllegalArgumentException("cannot nest $ under " + operator);
                        }
                    }
                }
                case "$not" -> {
                    if (isRegex(operand)) {
                        compileRegex(operand, null);
                    } else if (isOperatorDocument(operand)) {
                        validateField(operand);
                    } else {
                        matchesFieldNot(NO_VALUES, operand);
                    }
                }
                case "$elemMatch" -> {
                    if (operand instanceof Map<?, ?> criteria
                            && !criteria.isEmpty()
                            && isOperatorDocument(criteria)
                            && !TOP_LEVEL_OPERATORS.contains(String.valueOf(criteria.keySet().iterator().next()))) {
                        validateField(criteria);
                    } else {
                        matchesElemMatch(NO_VALUES, operand);
                    }
                }
                case "$regex", "$options" -> {
                    if (!operators.containsKey("$regex")) {
                        throw new IllegalArgumentException("$options needs a $regex");
                    }
                    compileRegex(operators.get("$regex"), operators.get("$options"));
                }
                // With no values to test, evaluation only parses the operand.
                default -> matchesOperatorDocument(NO_VALUES, singleOperator(operator, operand));
            }
        }
    }

    static boolean matches(Document document, Document filter) {
        Objects.requireNonNull(document, "document");
        Objects.requireNonNull(filter, "filter");

        for (Map.Entry<String, Object> criteria : filter.entrySet()) {
            String key = criteria.getKey();
            Object expected = criteria.getValue();

            if (isTopLevelOperator(key)) {
                if (!matchesTopLevelOperator(document, key, expected)) {
                    return false;
                }
                continue;
            }

            PathResolution path = resolvePathValues(document, key);
            if (!matchesField(path, expected)) {
                return false;
            }
        }
        return true;
    }

    static boolean matches(
            final Document document, final Document filter, final CollationSupport.Config collation) {
        final CollationSupport.Config previous = ACTIVE_COLLATION.get();
        ACTIVE_COLLATION.set(collation == null ? CollationSupport.Config.simple() : collation);
        try {
            return matches(document, filter);
        } finally {
            ACTIVE_COLLATION.set(previous);
        }
    }

    private static boolean isTopLevelOperator(String key) {
        return key.startsWith("$");
    }

    private static boolean matchesTopLevelOperator(Document document, String operator, Object definition) {
        switch (operator) {
            case "$and":
                for (Document clause : toDocumentList(operator, definition)) {
                    if (!matches(document, clause)) {
                        return false;
                    }
                }
                return true;
            case "$or":
                for (Document clause : toDocumentList(operator, definition)) {
                    if (matches(document, clause)) {
                        return true;
                    }
                }
                return false;
            case "$nor":
                for (Document clause : toDocumentList(operator, definition)) {
                    if (matches(document, clause)) {
                        return false;
                    }
                }
                return true;
            case "$comment":
                return true;
            case "$alwaysTrue":
                return true;
            case "$alwaysFalse":
                return false;
            case "$expr":
                return matchesExpression(document, definition);
            case "$jsonSchema":
                return matchesJsonSchema(document, definition);
            default:
                throw unknownTopLevelOperator(operator);
        }
    }

    private static IllegalArgumentException unknownTopLevelOperator(final String operator) {
        if (Set.of("$where", "$text").contains(operator)) {
            return new UnsupportedFeatureException(
                    "query.top_level_operator." + operator, "unsupported query operator: " + operator);
        }
        return new IllegalArgumentException("unknown top level operator: " + operator
                + ("$not".equals(operator)
                        ? ". If you are trying to negate an entire expression, use $nor."
                        : ". If you have a field name that starts with a '$' symbol, consider using $getField or $setField."));
    }

    // $expr evaluates with the aggregation expression evaluator, so comparisons follow BSON type order
    // and every supported aggregation expression is available.
    private static boolean matchesExpression(final Document document, final Object expression) {
        return AggregationExpressions.truthy(AggregationExpressions.evaluate(document, expression));
    }

    private static List<Document> toDocumentList(String operator, Object rawValue) {
        if (!(rawValue instanceof List<?> rawList)) {
            throw new IllegalArgumentException(operator + " must be an array");
        }
        if (rawList.isEmpty()) {
            throw new IllegalArgumentException("$and/$or/$nor must be a nonempty array");
        }

        List<Document> documents = new ArrayList<>(rawList.size());
        for (Object item : rawList) {
            documents.add(toDocument(operator, item));
        }
        return documents;
    }

    private static Document toDocument(String operator, Object rawValue) {
        if (!(rawValue instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(operator + " requires a document");
        }

        Document document = new Document();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw new IllegalArgumentException("query key must be a string");
            }
            document.put(key, entry.getValue());
        }
        return document;
    }

    private static boolean matchesField(PathResolution path, Object expected) {
        if (isOperatorDocument(expected)) {
            return matchesOperatorDocument(path, toStringKeyedMap((Map<?, ?>) expected, "operator document"));
        }
        if (expected instanceof Pattern pattern) {
            return matchesRegex(path, pattern);
        }
        if (expected instanceof BsonRegularExpression bsonPattern) {
            return matchesRegex(path, compileRegex(bsonPattern, null));
        }
        return matchesEq(path, expected);
    }

    private static boolean matchesOperatorDocument(PathResolution path, Map<String, Object> operators) {
        if (operators.containsKey("$options") && !operators.containsKey("$regex")) {
            throw new IllegalArgumentException("$options needs a $regex");
        }

        if (operators.containsKey("$regex")) {
            Pattern pattern = compileRegex(operators.get("$regex"), operators.get("$options"));
            if (!matchesRegex(path, pattern)) {
                return false;
            }
        }

        for (Map.Entry<String, Object> entry : operators.entrySet()) {
            String operator = entry.getKey();
            Object operand = entry.getValue();

            if ("$regex".equals(operator) || "$options".equals(operator)) {
                continue;
            }

            boolean matched;
            switch (operator) {
                case "$eq":
                    matched = matchesEq(path, operand);
                    break;
                case "$ne":
                    matched = matchesNe(path, operand);
                    break;
                case "$gt":
                    matched = matchesComparison(path, operand, ComparisonOperator.GT);
                    break;
                case "$gte":
                    matched = matchesComparison(path, operand, ComparisonOperator.GTE);
                    break;
                case "$lt":
                    matched = matchesComparison(path, operand, ComparisonOperator.LT);
                    break;
                case "$lte":
                    matched = matchesComparison(path, operand, ComparisonOperator.LTE);
                    break;
                case "$in":
                    matched = matchesIn(path, operand);
                    break;
                case "$nin":
                    matched = matchesNin(path, operand);
                    break;
                case "$exists":
                    matched = matchesExists(path, operand);
                    break;
                case "$type":
                    matched = matchesType(path, operand);
                    break;
                case "$size":
                    matched = matchesSize(path, operand);
                    break;
                case "$elemMatch":
                    matched = matchesElemMatch(path, operand);
                    break;
                case "$all":
                    matched = matchesAll(path, operand);
                    break;
                case "$mod":
                    matched = matchesMod(path, operand);
                    break;
                case "$bitsAllSet", "$bitsAnySet", "$bitsAllClear", "$bitsAnyClear":
                    matched = matchesBits(path, operator, BitMask.parse(operator, operand));
                    break;
                case "$not":
                    matched = matchesFieldNot(path, operand);
                    break;
                default:
                    if (UNSUPPORTED_FIELD_OPERATORS.contains(operator)) {
                        throw new UnsupportedFeatureException(
                                "query.field_operator." + operator, "unsupported query operator: " + operator);
                    }
                    throw new IllegalArgumentException("unknown operator: " + operator);
            }

            if (!matched) {
                return false;
            }
        }

        return true;
    }

    /**
     * Collects what a dotted path reaches. A document without the field contributes {@link #MISSING}, which
     * {@code null} predicates match; array elements that are not documents contribute nothing, so {@code {"a.b": null}}
     * does not match {@code {a: [1, 2]}} or {@code {a: []}}.
     */
    private static PathResolution resolvePathValues(Document document, String key) {
        List<Object> values = new ArrayList<>();
        collectPathValues(document, key.split("\\.", -1), 0, values);
        return new PathResolution(values, true);
    }

    private static void collectPathValues(
            Map<?, ?> document, String[] segments, int segmentIndex, List<Object> values) {
        String segment = segments[segmentIndex];
        if (!document.containsKey(segment)) {
            values.add(MISSING);
            return;
        }
        descend(document.get(segment), segments, segmentIndex + 1, values);
    }

    private static void descend(Object value, String[] segments, int segmentIndex, List<Object> values) {
        if (segmentIndex == segments.length) {
            values.add(value);
            return;
        }
        if (value instanceof Map<?, ?> map) {
            collectPathValues(map, segments, segmentIndex, values);
            return;
        }
        if (!(value instanceof List<?> list)) {
            values.add(MISSING);
            return;
        }
        // A numeric segment addresses a position and, in elements that are documents, also a field of that name.
        final Integer index = parseArrayIndexSegment(segments[segmentIndex]);
        if (index != null && index < list.size()) {
            descend(list.get(index), segments, segmentIndex + 1, values);
        }
        for (Object item : list) {
            if (item instanceof Map<?, ?> map && (index == null || map.containsKey(segments[segmentIndex]))) {
                collectPathValues(map, segments, segmentIndex, values);
            }
        }
        if (index != null && index >= list.size()) {
            values.add(MISSING);
        }
    }

    private static Integer parseArrayIndexSegment(final String segment) {
        if (segment.isEmpty() || (segment.length() > 1 && segment.charAt(0) == '0')) {
            return null;
        }
        for (int i = 0; i < segment.length(); i++) {
            if (segment.charAt(i) < '0' || segment.charAt(i) > '9') {
                return null;
            }
        }
        try {
            return Integer.parseInt(segment);
        } catch (NumberFormatException exception) {
            return null;
        }
    }

    private static boolean matchesEq(PathResolution path, Object expected) {
        if (expected instanceof Pattern pattern) {
            return matchesRegex(path, pattern);
        }
        if (expected instanceof BsonRegularExpression bsonPattern) {
            return matchesRegex(path, compileRegex(bsonPattern, null));
        }
        return path.anyValue(actual -> actual == MISSING ? expected == null : valueEquals(actual, expected));
    }

    private static boolean matchesNe(PathResolution path, Object expected) {
        if (isRegex(expected)) {
            throw new IllegalArgumentException("Can't have regex as arg to $ne.");
        }
        return !matchesEq(path, expected);
    }

    private static boolean isRegex(final Object value) {
        return value instanceof Pattern || value instanceof BsonRegularExpression;
    }

    private static boolean matchesComparison(
            PathResolution path, Object expected, ComparisonOperator operator) {
        if (isRegex(expected)) {
            throw new IllegalArgumentException("Can't have RegEx as arg to predicate over field");
        }
        return path.anyValue(actual -> matchesComparisonSingle(actual, expected, operator));
    }

    // Only values of the operand's type are in range; MinKey and MaxKey compare with every type.
    private static boolean matchesComparisonSingle(
            Object actual, Object expected, ComparisonOperator operator) {
        final Object value = actual == MISSING ? null : actual;
        final boolean anyType = expected instanceof MinKey || expected instanceof MaxKey;
        if (!anyType && !MongoValueComparator.sameType(value, expected)) {
            return false;
        }
        if (value instanceof Number left
                && expected instanceof Number right
                && BsonNumbers.isNaN(left) != BsonNumbers.isNaN(right)) {
            // Range predicates put NaN outside every range; only the sort order places it below the other numbers.
            return false;
        }
        final int comparison = MongoValueComparator.compare(value, expected, currentCollation());
        return switch (operator) {
            case GT -> comparison > 0;
            case GTE -> comparison >= 0;
            case LT -> comparison < 0;
            case LTE -> comparison <= 0;
        };
    }

    private static int compareNumbers(Number left, Number right) {
        return BsonNumbers.compare(left, right);
    }

    private static BigDecimal toBigDecimal(Number value) {
        return BsonNumbers.toBigDecimal(value);
    }

    private static boolean matchesIn(PathResolution path, Object operand) {
        return matchesAnyOf(path, "$in", operand);
    }

    private static boolean matchesNin(PathResolution path, Object operand) {
        return !matchesAnyOf(path, "$nin", operand);
    }

    private static boolean matchesAnyOf(PathResolution path, String operator, Object operand) {
        for (Object candidate : asOperandList(operator, operand)) {
            if (matchesEq(path, candidate)) {
                return true;
            }
        }
        return false;
    }

    private static List<Object> asOperandList(String operator, Object operand) {
        if (operand instanceof List<?> listOperand) {
            return new ArrayList<>(listOperand);
        }
        if (operand != null && operand.getClass().isArray()) {
            int length = Array.getLength(operand);
            List<Object> values = new ArrayList<>(length);
            for (int i = 0; i < length; i++) {
                values.add(Array.get(operand, i));
            }
            return values;
        }
        throw new IllegalArgumentException(operator + " needs an array");
    }

    private static boolean matchesExists(PathResolution path, Object operand) {
        return isTruthy(operand) == path.exists();
    }

    private static boolean isTruthy(final Object value) {
        if (value instanceof Boolean booleanValue) {
            return booleanValue;
        }
        return value instanceof Number number ? !BsonNumbers.isZero(number) : value != null;
    }

    private static boolean matchesType(PathResolution path, Object operand) {
        TypePredicate predicate = parseTypePredicate(operand);
        return path.anyValue(actual -> actual != MISSING && predicate.matches(actual));
    }

    private static TypePredicate parseTypePredicate(Object operand) {
        if (operand instanceof List<?> operands) {
            if (operands.isEmpty()) {
                throw new IllegalArgumentException("$type must match at least one type");
            }
            final List<TypePredicate> predicates = new ArrayList<>(operands.size());
            for (Object item : operands) {
                predicates.add(parseSingleType(item));
            }
            return value -> predicates.stream().anyMatch(predicate -> predicate.matches(value));
        }
        return parseSingleType(operand);
    }

    private static TypePredicate parseSingleType(final Object operand) {
        if (operand instanceof Number numberOperand) {
            final double code = numberOperand.doubleValue();
            final String alias = code == Math.rint(code) ? TYPE_ALIASES.get((int) code) : null;
            if (alias == null) {
                throw new IllegalArgumentException("Invalid numerical type code: " + operand);
            }
            return typePredicate(alias);
        }
        if (operand instanceof String alias) {
            return typePredicate(alias);
        }
        throw new IllegalArgumentException("type must be represented as a number or a string");
    }

    private static TypePredicate typePredicate(final String alias) {
        return switch (alias) {
            case "number" -> value -> value instanceof Number;
            case "double" -> value -> value instanceof Double || value instanceof Float;
            case "string" -> value -> value instanceof String;
            case "object" -> value -> value instanceof Map<?, ?>;
            case "array" -> value -> value instanceof List<?>;
            case "binData" -> value -> value instanceof Binary || value instanceof byte[] || value instanceof UUID;
            case "undefined" -> value -> value instanceof BsonUndefined;
            case "objectId" -> value -> value instanceof ObjectId;
            case "bool" -> value -> value instanceof Boolean;
            case "date" -> value -> value instanceof java.util.Date || value instanceof Instant;
            case "null" -> value -> value == null;
            case "regex" -> QueryMatcher::isRegex;
            case "dbPointer" -> value -> value instanceof BsonDbPointer;
            case "javascript" -> value -> value instanceof Code && !(value instanceof CodeWithScope);
            case "symbol" -> value -> value instanceof Symbol;
            case "javascriptWithScope" -> value -> value instanceof CodeWithScope || value instanceof CodeWScope;
            case "int" -> value -> value instanceof Integer;
            case "timestamp" -> value -> value instanceof BsonTimestamp;
            case "long" -> value -> value instanceof Long;
            case "decimal" -> value -> value instanceof Decimal128 || value instanceof BigDecimal;
            case "minKey" -> value -> value instanceof MinKey;
            case "maxKey" -> value -> value instanceof MaxKey;
            default -> throw new IllegalArgumentException("Unknown type name alias: " + alias);
        };
    }

    private static boolean matchesSize(PathResolution path, Object operand) {
        int expectedSize = parseNonNegativeInt("$size", operand);
        return path.anyLeaf(actual -> actual instanceof List<?> list && list.size() == expectedSize);
    }

    private static int parseNonNegativeInt(String operator, Object operand) {
        if (!(operand instanceof Number numberOperand)) {
            throw new IllegalArgumentException(operator + " requires a numeric value");
        }

        int value;
        try {
            value = toBigDecimal(numberOperand).intValueExact();
        } catch (ArithmeticException error) {
            throw new IllegalArgumentException(operator + " requires an integer value");
        }

        if (value < 0) {
            throw new IllegalArgumentException(operator + " requires a non-negative value");
        }
        return value;
    }

    private static boolean matchesElemMatch(PathResolution path, Object operand) {
        if (!(operand instanceof Map<?, ?> rawCriteria)) {
            throw new IllegalArgumentException("$elemMatch needs an Object");
        }
        return path.anyLeaf(actual -> {
            if (actual instanceof List<?> list) {
                for (Object element : list) {
                    if (matchesElemMatchElement(element, rawCriteria)) {
                        return true;
                    }
                }
            }
            return false;
        });
    }

    private static boolean matchesElemMatchElement(Object element, Map<?, ?> rawCriteria) {
        final Map<String, Object> criteria = toStringKeyedMap(rawCriteria, "$elemMatch criteria");
        if (hasLogicalCombinator(criteria)) {
            for (Map.Entry<String, Object> entry : criteria.entrySet()) {
                if (!matchesElemMatchClause(element, entry.getKey(), entry.getValue())) {
                    return false;
                }
            }
            return true;
        }
        if (isOperatorDocument(criteria)) {
            return matchesOperatorDocument(PathResolution.element(element), criteria);
        }

        final Document elementDocument = elementDocument(element);
        return elementDocument != null && matches(elementDocument, toDocument("$elemMatch", criteria));
    }

    // Field criteria see an element that is an array as a document keyed by position.
    private static Document elementDocument(final Object element) {
        if (element instanceof Map<?, ?> map) {
            return toDocument("$elemMatch element", map);
        }
        if (!(element instanceof List<?> list)) {
            return null;
        }
        final Document positions = new Document();
        for (int index = 0; index < list.size(); index++) {
            positions.put(Integer.toString(index), list.get(index));
        }
        return positions;
    }

    private static boolean hasLogicalCombinator(final Map<String, Object> criteria) {
        return criteria.containsKey("$and") || criteria.containsKey("$or") || criteria.containsKey("$nor");
    }

    private static boolean matchesElemMatchClause(final Object element, final String operator, final Object operand) {
        return switch (operator) {
            case "$and" -> {
                for (Document clause : toDocumentList("$and", operand)) {
                    rejectQueryOperator(clause);
                    if (!matchesElemMatchElement(element, clause)) {
                        yield false;
                    }
                }
                yield true;
            }
            case "$or" -> {
                boolean matched = false;
                for (Document clause : toDocumentList("$or", operand)) {
                    rejectQueryOperator(clause);
                    if (matchesElemMatchElement(element, clause)) {
                        matched = true;
                        break;
                    }
                }
                yield matched;
            }
            case "$nor" -> {
                for (Document clause : toDocumentList("$nor", operand)) {
                    rejectQueryOperator(clause);
                    if (matchesElemMatchElement(element, clause)) {
                        yield false;
                    }
                }
                yield true;
            }
            default -> {
                if (operator.startsWith("$")) {
                    yield matchesOperatorDocument(
                            PathResolution.element(element), singleOperator(operator, operand));
                }
                // A field predicate beside $and/$or/$nor applies to the element document, like in a query.
                final Document elementDocument = elementDocument(element);
                yield elementDocument != null && matches(elementDocument, new Document(operator, operand));
            }
        };
    }

    private static void rejectQueryOperator(final Document clause) {
        for (final String key : clause.keySet()) {
            if (key.startsWith("$") && !TOP_LEVEL_OPERATORS.contains(key)) {
                throw unknownTopLevelOperator(key);
            }
        }
    }

    private static Map<String, Object> singleOperator(final String operator, final Object operand) {
        final Map<String, Object> operatorDocument = new LinkedHashMap<>();
        operatorDocument.put(operator, operand);
        return operatorDocument;
    }

    // {$all: [x, y]} is x and y, each matched like {$eq: x}, so a scalar field or a path through documents can satisfy it.
    private static boolean matchesAll(PathResolution path, Object operand) {
        List<Object> requiredValues = asOperandList("$all", operand);
        if (requiredValues.isEmpty()) {
            return false;
        }
        for (Object required : requiredValues) {
            final boolean matched = required instanceof Map<?, ?> map && map.containsKey("$elemMatch")
                    ? matchesElemMatch(path, map.get("$elemMatch"))
                    : matchesEq(path, required);
            if (!matched) {
                return false;
            }
        }
        return true;
    }

    private static boolean matchesMod(final PathResolution path, final Object operand) {
        final long[] mod = parseMod(operand);
        return path.anyValue(actual -> {
            final Long value = actual instanceof Number number ? truncatedLong(number) : null;
            return value != null && value % mod[0] == mod[1];
        });
    }

    // Divisor, remainder and the field value are all truncated toward zero, so 6.5 counts as 6.
    private static long[] parseMod(final Object operand) {
        if (!(operand instanceof List<?> values)) {
            throw new IllegalArgumentException("malformed mod, needs to be an array");
        }
        if (values.size() != 2) {
            throw new IllegalArgumentException(
                    "malformed mod, " + (values.size() < 2 ? "not enough" : "too many") + " elements");
        }
        final Long divisor = values.get(0) instanceof Number number ? truncatedLong(number) : null;
        final Long remainder = values.get(1) instanceof Number number ? truncatedLong(number) : null;
        if (divisor == null) {
            throw new IllegalArgumentException("malformed mod, divisor value is invalid");
        }
        if (remainder == null) {
            throw new IllegalArgumentException("malformed mod, remainder value is invalid");
        }
        if (divisor == 0L) {
            throw new IllegalArgumentException("divisor cannot be 0");
        }
        return new long[] {divisor, remainder};
    }

    private static Long truncatedLong(final Number number) {
        if (!BsonNumbers.isFinite(number)) {
            return null;
        }
        final BigInteger whole = toBigDecimal(number).toBigInteger();
        return whole.bitLength() < Long.SIZE ? whole.longValue() : null;
    }

    private static boolean matchesBits(final PathResolution path, final String operator, final BitMask mask) {
        return path.anyValue(actual -> {
            final IntPredicate bits = bitsOf(actual);
            if (bits == null) {
                return false;
            }
            return switch (operator) {
                case "$bitsAllSet" -> mask.positions().stream().allMatch(bits::test);
                case "$bitsAnySet" -> mask.positions().stream().anyMatch(bits::test);
                case "$bitsAllClear" -> mask.positions().stream().noneMatch(bits::test);
                default -> !mask.positions().stream().allMatch(bits::test);
            };
        });
    }

    // Numbers are sign-extended beyond 64 bits; binary data is little-endian and zero beyond its end.
    private static IntPredicate bitsOf(final Object value) {
        if (value instanceof Number number) {
            if (!BsonNumbers.isFinite(number)) {
                return null;
            }
            final BigDecimal exact = toBigDecimal(number);
            final BigInteger whole = exact.toBigInteger();
            if (exact.compareTo(new BigDecimal(whole)) != 0 || whole.bitLength() >= Long.SIZE) {
                return null;
            }
            return whole::testBit;
        }
        final byte[] data = value instanceof Binary binary ? binary.getData() : value instanceof byte[] raw ? raw : null;
        return data == null
                ? null
                : position -> position / 8 < data.length && (data[position / 8] >> (position % 8) & 1) == 1;
    }

    private record BitMask(List<Integer> positions) {
        static BitMask parse(final String operator, final Object operand) {
            final List<Integer> positions = new ArrayList<>();
            if (operand instanceof List<?> values) {
                for (final Object value : values) {
                    final Long position = value instanceof Number number && AggregationExpressions.isIntegral(number)
                            ? truncatedLong(number)
                            : null;
                    if (position == null || position < 0 || position > Integer.MAX_VALUE) {
                        throw new IllegalArgumentException(
                                "Failed to parse bit position. Expected a non-negative number in: " + operator);
                    }
                    positions.add(position.intValue());
                }
                return new BitMask(positions);
            }
            final IntPredicate bits = bitsOf(operand);
            if (bits == null || (operand instanceof Number number && toBigDecimal(number).signum() < 0)) {
                throw new IllegalArgumentException("Expected a non-negative number in: " + operator);
            }
            final int length = operand instanceof Number ? Long.SIZE : binaryLength(operand) * 8;
            for (int position = 0; position < length; position++) {
                if (bits.test(position)) {
                    positions.add(position);
                }
            }
            return new BitMask(positions);
        }

        private static int binaryLength(final Object operand) {
            return operand instanceof Binary binary ? binary.getData().length : ((byte[]) operand).length;
        }
    }

    private static boolean matchesFieldNot(PathResolution path, Object operand) {
        if (operand instanceof Map<?, ?> mapOperand && isOperatorDocument(mapOperand)) {
            return !matchesOperatorDocument(path, toStringKeyedMap(mapOperand, "$not"));
        }
        if (operand instanceof Pattern pattern) {
            return !matchesRegex(path, pattern);
        }
        if (operand instanceof BsonRegularExpression bsonPattern) {
            return !matchesRegex(path, compileRegex(bsonPattern, null));
        }
        throw new IllegalArgumentException(
                operand instanceof Map<?, ?> map && map.isEmpty()
                        ? "$not cannot be empty"
                        : "$not needs a regex or a document");
    }

    private static boolean matchesRegex(PathResolution path, Pattern pattern) {
        return path.anyValue(actual -> actual instanceof CharSequence sequence
                ? pattern.matcher(sequence).find()
                : isRegex(actual) && regexEquals(actual, pattern));
    }

    private static boolean regexEquals(final Object stored, final Pattern pattern) {
        final Pattern storedPattern = compileRegex(stored, null);
        return storedPattern.pattern().equals(pattern.pattern()) && storedPattern.flags() == pattern.flags();
    }

    private static Pattern compileRegex(Object rawPattern, Object rawOptions) {
        int flags = parseRegexFlags(rawOptions);
        String expression;

        if (rawPattern instanceof Pattern pattern) {
            expression = pattern.pattern();
            flags |= pattern.flags();
        } else if (rawPattern instanceof BsonRegularExpression bsonPattern) {
            expression = bsonPattern.getPattern();
            flags |= parseRegexFlags(bsonPattern.getOptions());
        } else if (rawPattern instanceof String stringPattern) {
            expression = stringPattern;
        } else {
            throw new IllegalArgumentException("$regex has to be a string");
        }

        return Pattern.compile(expression, flags);
    }

    private static int parseRegexFlags(Object rawOptions) {
        if (rawOptions == null) {
            return 0;
        }
        if (!(rawOptions instanceof String options)) {
            throw new IllegalArgumentException("$options must be a string");
        }

        int flags = 0;
        for (int i = 0; i < options.length(); i++) {
            switch (options.charAt(i)) {
                case 'i':
                    flags |= Pattern.CASE_INSENSITIVE;
                    break;
                case 'm':
                    flags |= Pattern.MULTILINE;
                    break;
                case 's':
                    flags |= Pattern.DOTALL;
                    break;
                case 'x':
                    flags |= Pattern.COMMENTS;
                    break;
                case 'u':
                    flags |= Pattern.UNICODE_CASE;
                    break;
                default:
                    throw new IllegalArgumentException(" invalid flag in regex options: " + options.charAt(i));
            }
        }
        return flags;
    }

    private static Map<String, Object> toStringKeyedMap(Map<?, ?> rawMap, String context) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw new IllegalArgumentException(context + " key must be a string");
            }
            result.put(key, entry.getValue());
        }
        return result;
    }

    // The first key decides: {$gt: 1} is a predicate, {k: 1} a value. A DBRef is a value although its keys start with $.
    private static boolean isOperatorDocument(Object value) {
        if (!(value instanceof Map<?, ?> mapValue) || mapValue.isEmpty()) {
            return false;
        }
        final String first = String.valueOf(mapValue.keySet().iterator().next());
        return first.startsWith("$") && !DB_REF_FIELDS.contains(first);
    }

    private static boolean valueEquals(Object left, Object right) {
        return valueEquals(left, right, currentCollation());
    }

    private static boolean valueEquals(final Object left, final Object right, final CollationSupport.Config collation) {
        if (left == right) {
            return true;
        }
        return MongoValueComparator.sameType(left, right) && MongoValueComparator.compare(left, right, collation) == 0;
    }

    private static CollationSupport.Config currentCollation() {
        final CollationSupport.Config config = ACTIVE_COLLATION.get();
        return config == null ? CollationSupport.Config.simple() : config;
    }

    private static boolean matchesJsonSchema(final Document document, final Object schema) {
        if (!(schema instanceof Map<?, ?> rawSchema)) {
            throw new IllegalArgumentException("$jsonSchema requires a document");
        }
        return jsonSchemaMatches(document, toStringKeyedMap(rawSchema, "$jsonSchema"));
    }

    private static boolean jsonSchemaMatches(final Object value, final Map<String, Object> schema) {
        if (schema.containsKey("bsonType") && !jsonSchemaBsonType(value, schema.get("bsonType"))) {
            return false;
        }
        if (schema.containsKey("enum") && !jsonSchemaEnum(value, schema.get("enum"))) {
            return false;
        }
        if (schema.containsKey("minimum") && !jsonSchemaBound(value, schema.get("minimum"), true)) {
            return false;
        }
        if (schema.containsKey("maximum") && !jsonSchemaBound(value, schema.get("maximum"), false)) {
            return false;
        }
        if (!schema.containsKey("required")
                && !schema.containsKey("properties")
                && !schema.containsKey("additionalProperties")) {
            return true;
        }
        if (!(value instanceof Map<?, ?> rawObject) || value instanceof List<?>) {
            return true;
        }
        final Map<String, Object> object = toStringKeyedMap(rawObject, "$jsonSchema value");
        if (schema.containsKey("required") && !jsonSchemaRequired(object, schema.get("required"))) {
            return false;
        }
        final Map<String, Object> properties = schema.containsKey("properties")
                ? jsonSchemaProperties(schema.get("properties"))
                : Map.of();
        for (final Map.Entry<String, Object> property : properties.entrySet()) {
            if (!object.containsKey(property.getKey())) {
                continue;
            }
            if (!(property.getValue() instanceof Map<?, ?> propertySchema)) {
                throw new IllegalArgumentException("$jsonSchema properties values must be documents");
            }
            if (!jsonSchemaMatches(object.get(property.getKey()), toStringKeyedMap(propertySchema, "$jsonSchema properties"))) {
                return false;
            }
        }
        if (schema.containsKey("additionalProperties")
                && !jsonSchemaAdditionalProperties(object, properties, schema.get("additionalProperties"))) {
            return false;
        }
        return true;
    }

    private static boolean jsonSchemaBsonType(final Object value, final Object operand) {
        if (operand instanceof String typeName) {
            return jsonSchemaBsonTypeName(value, typeName);
        }
        if (operand instanceof List<?> typeNames) {
            if (typeNames.isEmpty()) {
                return false;
            }
            for (final Object typeName : typeNames) {
                if (!(typeName instanceof String name)) {
                    throw new IllegalArgumentException("$jsonSchema bsonType array must contain strings");
                }
                if (jsonSchemaBsonTypeName(value, name)) {
                    return true;
                }
            }
            return false;
        }
        throw new IllegalArgumentException("$jsonSchema bsonType must be a string or an array of strings");
    }

    private static boolean jsonSchemaBsonTypeName(final Object value, final String typeName) {
        return switch (typeName) {
            case "double" -> value instanceof Double || value instanceof Float;
            case "string" -> value instanceof String;
            case "object" -> value instanceof Map<?, ?> && !(value instanceof List<?>);
            case "array" -> value instanceof List<?>;
            case "binData" -> value instanceof org.bson.types.Binary || value instanceof byte[];
            case "objectId" -> value instanceof ObjectId;
            case "bool", "boolean" -> value instanceof Boolean;
            case "date" -> value instanceof java.util.Date || value instanceof Instant;
            case "null" -> value == null;
            case "regex" -> value instanceof Pattern || value instanceof BsonRegularExpression;
            case "int" -> value instanceof Integer;
            case "long" -> value instanceof Long;
            case "decimal" -> value instanceof Decimal128 || value instanceof BigDecimal;
            case "number" -> value instanceof Number;
            case "timestamp" -> value instanceof org.bson.BsonTimestamp;
            case "minKey" -> value instanceof org.bson.types.MinKey;
            case "maxKey" -> value instanceof org.bson.types.MaxKey;
            default -> throw new IllegalArgumentException("$jsonSchema bsonType is not supported: " + typeName);
        };
    }

    private static boolean jsonSchemaEnum(final Object value, final Object operand) {
        if (!(operand instanceof List<?> allowed)) {
            throw new IllegalArgumentException("$jsonSchema enum must be an array");
        }
        for (final Object candidate : allowed) {
            // $jsonSchema enum compares like $_internalSchemaEq: numbers by value, strings ignore the query collation.
            if (valueEquals(value, candidate, CollationSupport.Config.simple())) {
                return true;
            }
        }
        return false;
    }

    private static boolean jsonSchemaBound(final Object value, final Object bound, final boolean minimum) {
        if (!(bound instanceof Number boundNumber)) {
            throw new IllegalArgumentException(
                    "$jsonSchema " + (minimum ? "minimum" : "maximum") + " must be a number");
        }
        if (!(value instanceof Number valueNumber)) {
            return true;
        }
        final int compared = compareNumbers(valueNumber, boundNumber);
        return minimum ? compared >= 0 : compared <= 0;
    }

    private static boolean jsonSchemaRequired(final Map<String, Object> object, final Object operand) {
        if (!(operand instanceof List<?> requiredNames)) {
            throw new IllegalArgumentException("$jsonSchema required must be an array of strings");
        }
        for (final Object requiredName : requiredNames) {
            if (!(requiredName instanceof String name)) {
                throw new IllegalArgumentException("$jsonSchema required must be an array of strings");
            }
            if (!object.containsKey(name)) {
                return false;
            }
        }
        return true;
    }

    private static Map<String, Object> jsonSchemaProperties(final Object operand) {
        if (!(operand instanceof Map<?, ?> rawProperties)) {
            throw new IllegalArgumentException("$jsonSchema properties must be a document");
        }
        return toStringKeyedMap(rawProperties, "$jsonSchema properties");
    }

    private static boolean jsonSchemaAdditionalProperties(
            final Map<String, Object> object, final Map<String, Object> properties, final Object operand) {
        if (operand instanceof Boolean allowed) {
            if (allowed) {
                return true;
            }
            for (final String key : object.keySet()) {
                if (!properties.containsKey(key)) {
                    return false;
                }
            }
            return true;
        }
        if (operand instanceof Map<?, ?> rawSchema) {
            final Map<String, Object> schema = toStringKeyedMap(rawSchema, "$jsonSchema additionalProperties");
            for (final Map.Entry<String, Object> entry : object.entrySet()) {
                if (properties.containsKey(entry.getKey())) {
                    continue;
                }
                if (!jsonSchemaMatches(entry.getValue(), schema)) {
                    return false;
                }
            }
            return true;
        }
        throw new IllegalArgumentException("$jsonSchema additionalProperties must be a boolean or a document");
    }

    private enum ComparisonOperator {
        GT,
        GTE,
        LT,
        LTE
    }

    private interface TypePredicate {
        boolean matches(Object value);
    }

    private record PathResolution(List<Object> values, boolean expandArrays) {
        /** A single array element under {@code $elemMatch}: an element that is itself an array is not searched. */
        private static PathResolution element(Object element) {
            return new PathResolution(Collections.singletonList(element), false);
        }

        private boolean exists() {
            return anyLeaf(value -> value != MISSING);
        }

        /** Tests each value the path reaches, with an array as one value. */
        private boolean anyLeaf(final Predicate<Object> predicate) {
            for (final Object value : values) {
                if (predicate.test(value)) {
                    return true;
                }
            }
            return false;
        }

        /** Tests each value the path reaches; an array is tested as a whole and element by element. */
        private boolean anyValue(final Predicate<Object> predicate) {
            for (final Object value : values) {
                if (predicate.test(value)) {
                    return true;
                }
                if (expandArrays && value instanceof List<?> list) {
                    for (final Object item : list) {
                        if (predicate.test(item)) {
                            return true;
                        }
                    }
                }
            }
            return false;
        }
    }
}
