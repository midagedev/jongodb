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

    private static final Set<String> TOP_LEVEL_OPERATORS = Set.of("$and", "$or", "$nor", "$expr", "$jsonSchema", "$comment");

    private static final Set<String> UNSUPPORTED_FIELD_OPERATORS = Set.of(
            "$geoWithin", "$geoIntersects", "$near", "$nearSphere", "$geoNear", "$within", "$maxDistance", "$minDistance");

    private static final Set<String> DB_REF_FIELDS = Set.of("$ref", "$id", "$db");

    private QueryMatcher() {}

    /** Rejects a malformed filter before any document is read, so the error does not depend on the data. */
    public static void validate(final Document filter) {
        FilterSyntax.requireValid(filter);
    }

    public static boolean matches(Document document, Document filter) {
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

    public static boolean matches(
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
                return JsonSchema.parse(definition).matches(document);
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
                    // {$eq: /x/} compares with a stored regex; only {field: /x/} runs the pattern.
                    matched = isRegex(operand)
                            ? path.anyValue(actual -> isRegex(actual) && regexEquals(actual, compileRegex(operand, null)))
                            : matchesEq(path, operand);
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
            final Object item = list.get(index);
            if (item instanceof List<?> && segmentIndex + 1 == segments.length) {
                values.add(new Positioned(item));
            } else {
                descend(item, segments, segmentIndex + 1, values);
            }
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
        if (operand instanceof Number number && BsonTypeNames.isCode(number.intValue())) {
            return value -> BsonTypeNames.matches(value, number.intValue());
        }
        if (operand instanceof String alias && BsonTypeNames.isAlias(alias)) {
            return value -> BsonTypeNames.matches(value, alias);
        }
        throw new IllegalArgumentException("unknown $type operand: " + operand);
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
        final Document criteria = toDocument("$elemMatch", rawCriteria);
        if (isValueCriteria(criteria)) {
            return matchesOperatorDocument(PathResolution.element(element), criteria);
        }
        final Document elementDocument = elementDocument(element);
        return elementDocument != null && matches(elementDocument, criteria);
    }

    /** {@code {$gt: 1}} tests an element itself; field names and logical operators query it as a document. */
    static boolean isValueCriteria(final Map<?, ?> criteria) {
        return isOperatorDocument(criteria)
                && !TOP_LEVEL_OPERATORS.contains(String.valueOf(criteria.keySet().iterator().next()));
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

    static int parseRegexFlags(Object rawOptions) {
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
    static boolean isOperatorDocument(Object value) {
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

    private enum ComparisonOperator {
        GT,
        GTE,
        LT,
        LTE
    }

    private interface TypePredicate {
        boolean matches(Object value);
    }

    /** An array reached by its position in another array; unlike other arrays it is not searched for elements. */
    private record Positioned(Object array) {}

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
                if (predicate.test(value instanceof Positioned positioned ? positioned.array() : value)) {
                    return true;
                }
            }
            return false;
        }

        /** Tests each value the path reaches; an array is tested as a whole and element by element. */
        private boolean anyValue(final Predicate<Object> predicate) {
            for (final Object value : values) {
                if (predicate.test(value instanceof Positioned positioned ? positioned.array() : value)) {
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
