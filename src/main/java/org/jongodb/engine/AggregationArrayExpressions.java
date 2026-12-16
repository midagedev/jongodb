package org.jongodb.engine;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;
import org.bson.types.Decimal128;

/**
 * Array, set, object, variable-binding ({@code $let}, {@code $map}, {@code $filter}, {@code $reduce}),
 * {@code $switch}, and array-reducing numeric ({@code $sum}, {@code $avg}, {@code $stdDevPop},
 * {@code $stdDevSamp}) aggregation expressions.
 */
final class AggregationArrayExpressions {
    private AggregationArrayExpressions() {}

    static Object evaluateOperator(final Document source, final String operator, final Object operand) {
        return switch (operator) {
            case "$let" -> evaluateLet(source, operand);
            case "$map" -> evaluateMap(source, operand);
            case "$filter" -> evaluateFilter(source, operand);
            case "$reduce" -> evaluateReduce(source, operand);
            case "$switch" -> evaluateSwitch(source, operand);
            case "$arrayElemAt" -> evaluateArrayElemAt(source, operand);
            case "$first" -> evaluateFirstLast(source, operand, "$first", true);
            case "$last" -> evaluateFirstLast(source, operand, "$last", false);
            case "$in" -> evaluateIn(source, operand);
            case "$indexOfArray" -> evaluateIndexOfArray(source, operand);
            case "$slice" -> evaluateSlice(source, operand);
            case "$reverseArray" -> evaluateReverseArray(source, operand);
            case "$concatArrays" -> evaluateConcatArrays(source, operand);
            case "$isArray" -> evaluate(source, AggregationExpressions.soleExpression(operand, "$isArray"))
                    instanceof List<?>;
            case "$range" -> evaluateRange(source, operand);
            case "$zip" -> evaluateZip(source, operand);
            case "$arrayToObject" -> evaluateArrayToObject(source, operand);
            case "$objectToArray" -> evaluateObjectToArray(source, operand);
            case "$anyElementTrue" -> evaluateElementsTrue(source, operand, "$anyElementTrue", true);
            case "$allElementsTrue" -> evaluateElementsTrue(source, operand, "$allElementsTrue", false);
            case "$sortArray" -> evaluateSortArray(source, operand);
            case "$setUnion" -> evaluateSetUnion(source, operand);
            case "$setIntersection" -> evaluateSetIntersection(source, operand);
            case "$setDifference" -> evaluateSetDifference(source, operand);
            case "$setEquals" -> evaluateSetEquals(source, operand);
            case "$setIsSubset" -> evaluateSetIsSubset(source, operand);
            case "$getField" -> evaluateGetField(source, operand);
            case "$setField" -> evaluateSetField(source, operand, false);
            case "$unsetField" -> evaluateSetField(source, operand, true);
            case "$sum" -> sum(numericOperands(source, operand));
            case "$avg" -> average(numericOperands(source, operand));
            case "$stdDevPop" -> standardDeviation(numericOperands(source, operand), false);
            case "$stdDevSamp" -> standardDeviation(numericOperands(source, operand), true);
            default -> AggregationExpressions.UNHANDLED;
        };
    }

    // ---- variables and higher-order operators ----

    private static Object evaluateLet(final Document source, final Object operand) {
        final Map<String, Object> definition = definition(operand, "$let", Set.of("vars", "in"), Set.of("vars", "in"));
        if (!(definition.get("vars") instanceof Map<?, ?> rawVars)) {
            throw new IllegalArgumentException("invalid parameter: expected an object (vars)");
        }
        // Every binding is evaluated in the outer scope before any of them becomes visible.
        final Map<String, Object> bound = new LinkedHashMap<>();
        for (final Map.Entry<String, Object> entry : AggregationExpressions.stringMap(rawVars).entrySet()) {
            final String name = AggregationExpressions.requireVariableName(entry.getKey(), "$let");
            bound.put(name, evaluate(source, entry.getValue()));
        }
        final Object body = definition.get("in");
        return AggregationExpressions.withVariables(bound, () -> evaluate(source, body));
    }

    private static Object evaluateMap(final Document source, final Object operand) {
        final Map<String, Object> definition =
                definition(operand, "$map", Set.of("input", "as", "in"), Set.of("input", "in"));
        final String name = definition.containsKey("as")
                ? AggregationExpressions.requireVariableName(definition.get("as"), "$map")
                : "this";
        final Object input = evaluate(source, definition.get("input"));
        if (isNullish(input)) {
            return null;
        }
        final List<?> items = requireList(input, "input to $map must be an array not ");
        final Object body = definition.get("in");
        final List<Object> mapped = new ArrayList<>(items.size());
        for (final Object item : items) {
            final Object value = AggregationExpressions.withVariable(name, item, () -> evaluate(source, body));
            mapped.add(AggregationExpressions.nullIfMissing(value));
        }
        return mapped;
    }

    private static Object evaluateFilter(final Document source, final Object operand) {
        final Map<String, Object> definition =
                definition(operand, "$filter", Set.of("input", "as", "cond", "limit"), Set.of("input", "cond"));
        final String name = definition.containsKey("as")
                ? AggregationExpressions.requireVariableName(definition.get("as"), "$filter")
                : "this";
        final Object input = evaluate(source, definition.get("input"));
        if (isNullish(input)) {
            return null;
        }
        final List<?> items = requireList(input, "input to $filter must be an array not ");
        int limit = Integer.MAX_VALUE;
        if (definition.containsKey("limit")) {
            final Object limitValue = evaluate(source, definition.get("limit"));
            if (!isNullish(limitValue)) {
                limit = readInt(limitValue, "$filter: limit");
                if (limit < 1) {
                    throw new IllegalArgumentException(
                            "$filter: limit must be greater than 0: " + limit);
                }
            }
        }
        final Object condition = definition.get("cond");
        final List<Object> kept = new ArrayList<>();
        for (final Object item : items) {
            if (kept.size() >= limit) {
                break;
            }
            final Object verdict = AggregationExpressions.withVariable(name, item, () -> evaluate(source, condition));
            if (AggregationExpressions.truthy(verdict)) {
                kept.add(DocumentCopies.copyAny(item));
            }
        }
        return kept;
    }

    private static Object evaluateReduce(final Document source, final Object operand) {
        final Map<String, Object> definition = definition(
                operand, "$reduce", Set.of("input", "initialValue", "in"), Set.of("input", "initialValue", "in"));
        final Object input = evaluate(source, definition.get("input"));
        if (isNullish(input)) {
            return null;
        }
        final List<?> items = requireList(input, "$reduce requires that 'input' be an array, found: ");
        Object accumulated = evaluate(source, definition.get("initialValue"));
        final Object body = definition.get("in");
        for (final Object item : items) {
            final Map<String, Object> bound = new LinkedHashMap<>();
            bound.put("value", accumulated);
            bound.put("this", item);
            accumulated = AggregationExpressions.withVariables(bound, () -> evaluate(source, body));
        }
        return accumulated;
    }

    private static Object evaluateSwitch(final Document source, final Object operand) {
        final Map<String, Object> definition =
                definition(operand, "$switch", Set.of("branches", "default"), Set.of("branches"));
        if (!(definition.get("branches") instanceof List<?> branches)) {
            throw new IllegalArgumentException("$switch expected an array for 'branches'");
        }
        for (final Object rawBranch : branches) {
            final Map<String, Object> branch = definition(rawBranch, "$switch branch", Set.of("case", "then"), Set.of("case", "then"));
            if (AggregationExpressions.truthy(evaluate(source, branch.get("case")))) {
                return evaluate(source, branch.get("then"));
            }
        }
        if (!definition.containsKey("default")) {
            throw new IllegalArgumentException(
                    "$switch could not find a matching branch for an input, and no default was specified.");
        }
        return evaluate(source, definition.get("default"));
    }

    // ---- arrays ----

    private static Object evaluateArrayElemAt(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$arrayElemAt", 2, 2);
        final Object array = evaluate(source, arguments.get(0));
        final Object indexValue = evaluate(source, arguments.get(1));
        if (isNullish(array) || isNullish(indexValue)) {
            return null;
        }
        final List<?> items = requireList(array, "$arrayElemAt's first argument must be an array, but is ");
        final int index = readInt(indexValue, "$arrayElemAt's second argument");
        final int resolved = index < 0 ? items.size() + index : index;
        if (resolved < 0 || resolved >= items.size()) {
            return AggregationExpressions.missing();
        }
        return DocumentCopies.copyAny(items.get(resolved));
    }

    private static Object evaluateFirstLast(
            final Document source, final Object operand, final String operator, final boolean first) {
        final Object value = evaluate(source, AggregationExpressions.soleExpression(operand, operator));
        if (isNullish(value)) {
            return null;
        }
        final List<?> items = requireList(value, operator + "'s argument must be an array, but is ");
        if (items.isEmpty()) {
            return AggregationExpressions.missing();
        }
        return DocumentCopies.copyAny(items.get(first ? 0 : items.size() - 1));
    }

    private static Object evaluateIn(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$in", 2, 2);
        final Object needle = AggregationExpressions.nullIfMissing(evaluate(source, arguments.get(0)));
        final Object haystack = evaluate(source, arguments.get(1));
        if (!(haystack instanceof List<?> items)) {
            throw new IllegalArgumentException(
                    "$in requires an array as a second argument, found: " + typeName(haystack));
        }
        for (final Object item : items) {
            if (MongoValueComparator.equals(needle, item)) {
                return true;
            }
        }
        return false;
    }

    private static Object evaluateIndexOfArray(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$indexOfArray", 2, null);
        if (arguments.size() > 4) {
            throw new IllegalArgumentException("$indexOfArray takes at most 4 arguments");
        }
        final Object array = evaluate(source, arguments.get(0));
        if (isNullish(array)) {
            return null;
        }
        final List<?> items = requireList(array, "$indexOfArray requires an array as a first argument, found: ");
        final Object needle = AggregationExpressions.nullIfMissing(evaluate(source, arguments.get(1)));
        final int start = arguments.size() > 2
                ? AggregationExpressions.readNonNegativeInt(evaluate(source, arguments.get(2)), "$indexOfArray start")
                : 0;
        final int end = arguments.size() > 3
                ? Math.min(
                        items.size(),
                        AggregationExpressions.readNonNegativeInt(evaluate(source, arguments.get(3)), "$indexOfArray end"))
                : items.size();
        for (int index = start; index < end; index++) {
            if (MongoValueComparator.equals(needle, items.get(index))) {
                return index;
            }
        }
        return -1;
    }

    private static Object evaluateSlice(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$slice", 2, null);
        if (arguments.size() > 3) {
            throw new IllegalArgumentException("$slice takes at most 3 arguments");
        }
        final List<Object> values = new ArrayList<>(arguments.size());
        for (final Object argument : arguments) {
            final Object value = evaluate(source, argument);
            if (isNullish(value)) {
                return null;
            }
            values.add(value);
        }
        final List<?> items = requireList(values.get(0), "First argument to $slice must be an array, but is of type: ");
        final int size = items.size();
        final int from;
        final int to;
        if (values.size() == 2) {
            final int count = readInt(values.get(1), "Second argument to $slice");
            if (count >= 0) {
                from = 0;
                to = Math.min(size, count);
            } else {
                from = Math.max(0, size + count);
                to = size;
            }
        } else {
            final int position = readInt(values.get(1), "Second argument to $slice");
            final int count = readInt(values.get(2), "Third argument to $slice");
            if (count <= 0) {
                throw new IllegalArgumentException(
                        "Third argument to $slice must be positive: " + count);
            }
            from = position >= 0 ? Math.min(size, position) : Math.max(0, size + position);
            to = (int) Math.min(size, (long) from + count);
        }
        return copyList(items.subList(from, to));
    }

    private static Object evaluateReverseArray(final Document source, final Object operand) {
        final Object value = evaluate(source, AggregationExpressions.soleExpression(operand, "$reverseArray"));
        if (isNullish(value)) {
            return null;
        }
        final List<Object> reversed = copyList(requireList(value, "$reverseArray argument must be an array, but was of type: "));
        Collections.reverse(reversed);
        return reversed;
    }

    private static Object evaluateConcatArrays(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$concatArrays", 0, null);
        final List<Object> concatenated = new ArrayList<>();
        for (final Object argument : arguments) {
            final Object value = evaluate(source, argument);
            if (isNullish(value)) {
                return null;
            }
            concatenated.addAll(copyList(requireList(value, "$concatArrays only supports arrays, not ")));
        }
        return concatenated;
    }

    private static Object evaluateRange(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$range", 2, null);
        if (arguments.size() > 3) {
            throw new IllegalArgumentException("$range takes at most 3 arguments");
        }
        final int start = readInt(evaluate(source, arguments.get(0)), "$range requires a starting value that");
        final int end = readInt(evaluate(source, arguments.get(1)), "$range requires an ending value that");
        final int step = arguments.size() == 3
                ? readInt(evaluate(source, arguments.get(2)), "$range requires a step value that")
                : 1;
        if (step == 0) {
            throw new IllegalArgumentException("$range requires a non-zero step value");
        }
        final List<Object> range = new ArrayList<>();
        for (long current = start; step > 0 ? current < end : current > end; current += step) {
            range.add((int) current);
        }
        return range;
    }

    private static Object evaluateZip(final Document source, final Object operand) {
        final Map<String, Object> definition = definition(
                operand, "$zip", Set.of("inputs", "useLongestLength", "defaults"), Set.of("inputs"));
        if (!(definition.get("inputs") instanceof List<?> inputExpressions)) {
            throw new IllegalArgumentException("inputs must be an array of expressions");
        }
        final Object longestValue = definition.getOrDefault("useLongestLength", false);
        if (!(longestValue instanceof Boolean useLongest)) {
            throw new IllegalArgumentException("useLongestLength must be a bool");
        }
        final List<List<?>> inputs = new ArrayList<>(inputExpressions.size());
        for (final Object expression : inputExpressions) {
            final Object value = evaluate(source, expression);
            if (isNullish(value)) {
                return null;
            }
            inputs.add(requireList(value, "$zip found a non-array expression in input: "));
        }
        List<?> defaults = null;
        if (definition.containsKey("defaults")) {
            if (!useLongest) {
                throw new IllegalArgumentException("cannot specify defaults unless useLongestLength is true");
            }
            final Object defaultsValue = evaluate(source, definition.get("defaults"));
            defaults = requireList(defaultsValue, "defaults must be an array, not ");
            if (defaults.size() != inputs.size()) {
                throw new IllegalArgumentException("defaults and inputs must have the same length");
            }
        }
        int length = useLongest ? 0 : Integer.MAX_VALUE;
        for (final List<?> input : inputs) {
            length = useLongest ? Math.max(length, input.size()) : Math.min(length, input.size());
        }
        if (inputs.isEmpty()) {
            length = 0;
        }
        final List<Object> zipped = new ArrayList<>(length);
        for (int row = 0; row < length; row++) {
            final List<Object> tuple = new ArrayList<>(inputs.size());
            for (int column = 0; column < inputs.size(); column++) {
                final List<?> input = inputs.get(column);
                if (row < input.size()) {
                    tuple.add(DocumentCopies.copyAny(input.get(row)));
                } else {
                    tuple.add(defaults == null ? null : DocumentCopies.copyAny(defaults.get(column)));
                }
            }
            zipped.add(tuple);
        }
        return zipped;
    }

    private static Object evaluateArrayToObject(final Document source, final Object operand) {
        final Object value = evaluate(source, AggregationExpressions.soleExpression(operand, "$arrayToObject"));
        if (isNullish(value)) {
            return null;
        }
        final List<?> items = requireList(value, "$arrayToObject requires an array input, found: ");
        final Document output = new Document();
        for (final Object item : items) {
            final Object key;
            final Object fieldValue;
            if (item instanceof List<?> pair) {
                if (pair.size() != 2) {
                    throw new IllegalArgumentException(
                            "$arrayToObject requires an array of size 2 arrays,found array of size: " + pair.size());
                }
                key = pair.get(0);
                fieldValue = pair.get(1);
            } else if (item instanceof Map<?, ?> entry) {
                if (entry.size() != 2 || !entry.containsKey("k") || !entry.containsKey("v")) {
                    throw new IllegalArgumentException(
                            "$arrayToObject requires an object with keys 'k' and 'v'.");
                }
                key = entry.get("k");
                fieldValue = entry.get("v");
            } else {
                throw new IllegalArgumentException(
                        "Unrecognised input type format for $arrayToObject: " + typeName(item));
            }
            if (!(key instanceof String name)) {
                throw new IllegalArgumentException(
                        "$arrayToObject requires keys of type string, found: " + typeName(key));
            }
            if (name.indexOf('\0') >= 0) {
                throw new IllegalArgumentException("Key field cannot contain an embedded null byte");
            }
            output.put(name, DocumentCopies.copyAny(fieldValue));
        }
        return output;
    }

    private static Object evaluateObjectToArray(final Document source, final Object operand) {
        final Object value = evaluate(source, AggregationExpressions.soleExpression(operand, "$objectToArray"));
        if (isNullish(value)) {
            return null;
        }
        if (!(value instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(
                    "$objectToArray requires a document input, found: " + typeName(value));
        }
        final List<Object> entries = new ArrayList<>(map.size());
        for (final Map.Entry<?, ?> entry : map.entrySet()) {
            entries.add(new Document("k", String.valueOf(entry.getKey()))
                    .append("v", DocumentCopies.copyAny(entry.getValue())));
        }
        return entries;
    }

    private static Object evaluateElementsTrue(
            final Document source, final Object operand, final String operator, final boolean any) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, operator, 1, 1);
        final Object value = evaluate(source, arguments.get(0));
        final List<?> items = requireList(value, operator + "'s argument must be an array, but is ");
        for (final Object item : items) {
            final boolean truth = AggregationExpressions.truthy(item);
            if (any && truth) {
                return true;
            }
            if (!any && !truth) {
                return false;
            }
        }
        return !any;
    }

    private static Object evaluateSortArray(final Document source, final Object operand) {
        final Map<String, Object> definition =
                definition(operand, "$sortArray", Set.of("input", "sortBy"), Set.of("input", "sortBy"));
        final Object sortBy = definition.get("sortBy");
        final Comparator<Object> comparator;
        if (sortBy instanceof Number direction) {
            final int sign = sortDirection(direction);
            comparator = (left, right) -> sign * MongoValueComparator.compare(left, right);
        } else if (sortBy instanceof Map<?, ?> rawSpec && !rawSpec.isEmpty()) {
            final Map<String, Object> spec = AggregationExpressions.stringMap(rawSpec);
            final Map<String, Integer> directions = new LinkedHashMap<>();
            for (final Map.Entry<String, Object> entry : spec.entrySet()) {
                if (!(entry.getValue() instanceof Number direction)) {
                    throw new IllegalArgumentException("$sortArray sort direction must be 1 or -1");
                }
                directions.put(entry.getKey(), sortDirection(direction));
            }
            comparator = (left, right) -> {
                for (final Map.Entry<String, Integer> entry : directions.entrySet()) {
                    final Object leftValue = AggregationExpressions.nullIfMissing(
                            AggregationExpressions.resolvePath(left, entry.getKey()));
                    final Object rightValue = AggregationExpressions.nullIfMissing(
                            AggregationExpressions.resolvePath(right, entry.getKey()));
                    final int compared = MongoValueComparator.compare(leftValue, rightValue);
                    if (compared != 0) {
                        return entry.getValue() * compared;
                    }
                }
                return 0;
            };
        } else {
            throw new IllegalArgumentException("$sortArray requires sortBy to be 1, -1, or a sort document");
        }
        final Object input = evaluate(source, definition.get("input"));
        if (isNullish(input)) {
            return null;
        }
        final List<Object> sorted = copyList(requireList(input, "The input argument to $sortArray must be an array, but was of type: "));
        sorted.sort(comparator);
        return sorted;
    }

    private static int sortDirection(final Number direction) {
        final double value = direction.doubleValue();
        if (value == 1d) {
            return 1;
        }
        if (value == -1d) {
            return -1;
        }
        throw new IllegalArgumentException("$sortArray sort direction must be 1 or -1");
    }

    // ---- sets ----

    private static List<List<?>> setOperands(
            final Document source, final Object operand, final String operator, final int minimum, final Integer exact,
            final boolean nullYieldsNull) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, operator, minimum, exact);
        final List<List<?>> sets = new ArrayList<>(arguments.size());
        for (final Object argument : arguments) {
            final Object value = evaluate(source, argument);
            if (nullYieldsNull && isNullish(value)) {
                return null;
            }
            sets.add(requireList(value, "All operands of " + operator + " must be arrays. One argument is of type: "));
        }
        return sets;
    }

    private static Object evaluateSetUnion(final Document source, final Object operand) {
        final List<List<?>> sets = setOperands(source, operand, "$setUnion", 0, null, true);
        if (sets == null) {
            return null;
        }
        final List<Object> union = new ArrayList<>();
        for (final List<?> set : sets) {
            for (final Object item : set) {
                addDistinct(union, item);
            }
        }
        return union;
    }

    private static Object evaluateSetIntersection(final Document source, final Object operand) {
        final List<List<?>> sets = setOperands(source, operand, "$setIntersection", 0, null, true);
        if (sets == null) {
            return null;
        }
        if (sets.isEmpty()) {
            return new ArrayList<>();
        }
        final List<Object> intersection = new ArrayList<>();
        for (final Object item : sets.get(0)) {
            boolean everywhere = true;
            for (int index = 1; index < sets.size() && everywhere; index++) {
                everywhere = containsValue(sets.get(index), item);
            }
            if (everywhere) {
                addDistinct(intersection, item);
            }
        }
        return intersection;
    }

    private static Object evaluateSetDifference(final Document source, final Object operand) {
        final List<List<?>> sets = setOperands(source, operand, "$setDifference", 2, 2, true);
        if (sets == null) {
            return null;
        }
        final List<Object> difference = new ArrayList<>();
        for (final Object item : sets.get(0)) {
            if (!containsValue(sets.get(1), item)) {
                addDistinct(difference, item);
            }
        }
        return difference;
    }

    private static Object evaluateSetEquals(final Document source, final Object operand) {
        final List<List<?>> sets = setOperands(source, operand, "$setEquals", 2, null, false);
        final List<?> first = sets.get(0);
        for (int index = 1; index < sets.size(); index++) {
            if (!isSubset(first, sets.get(index)) || !isSubset(sets.get(index), first)) {
                return false;
            }
        }
        return true;
    }

    private static Object evaluateSetIsSubset(final Document source, final Object operand) {
        final List<List<?>> sets = setOperands(source, operand, "$setIsSubset", 2, 2, false);
        return isSubset(sets.get(0), sets.get(1));
    }

    private static boolean isSubset(final List<?> candidate, final List<?> superset) {
        for (final Object item : candidate) {
            if (!containsValue(superset, item)) {
                return false;
            }
        }
        return true;
    }

    private static boolean containsValue(final List<?> values, final Object candidate) {
        for (final Object value : values) {
            if (MongoValueComparator.equals(value, candidate)) {
                return true;
            }
        }
        return false;
    }

    private static void addDistinct(final List<Object> output, final Object candidate) {
        if (!containsValue(output, candidate)) {
            output.add(DocumentCopies.copyAny(candidate));
        }
    }

    // ---- objects ----

    private static Object evaluateGetField(final Document source, final Object operand) {
        final Object fieldExpression;
        final Object inputExpression;
        if (operand instanceof Map<?, ?> rawDefinition && rawDefinition.containsKey("field")) {
            final Map<String, Object> definition =
                    definition(operand, "$getField", Set.of("field", "input"), Set.of("field"));
            fieldExpression = definition.get("field");
            inputExpression = definition.getOrDefault("input", "$$CURRENT");
        } else {
            fieldExpression = operand;
            inputExpression = "$$CURRENT";
        }
        final String field = requireFieldName(evaluate(source, fieldExpression), "$getField");
        final Object input = evaluate(source, inputExpression);
        if (isNullish(input)) {
            return null;
        }
        if (!(input instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(
                    "$getField requires 'input' to evaluate to type Object, but got " + typeName(input));
        }
        return map.containsKey(field) ? DocumentCopies.copyAny(map.get(field)) : AggregationExpressions.missing();
    }

    private static Object evaluateSetField(final Document source, final Object operand, final boolean unset) {
        final String operator = unset ? "$unsetField" : "$setField";
        final Map<String, Object> definition = unset
                ? definition(operand, operator, Set.of("field", "input"), Set.of("field", "input"))
                : definition(operand, operator, Set.of("field", "input", "value"), Set.of("field", "input", "value"));
        final String field = requireFieldName(evaluate(source, definition.get("field")), operator);
        final Object input = evaluate(source, definition.get("input"));
        if (isNullish(input)) {
            return null;
        }
        if (!(input instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(
                    operator + " requires 'input' to evaluate to type Object, but got " + typeName(input));
        }
        final Document output = new Document();
        for (final Map.Entry<?, ?> entry : map.entrySet()) {
            output.put(String.valueOf(entry.getKey()), DocumentCopies.copyAny(entry.getValue()));
        }
        final Object value = unset ? AggregationExpressions.missing() : evaluate(source, definition.get("value"));
        if (AggregationExpressions.isMissing(value)) {
            output.remove(field);
        } else {
            output.put(field, DocumentCopies.copyAny(value));
        }
        return output;
    }

    private static String requireFieldName(final Object value, final String operator) {
        if (!(value instanceof String field)) {
            throw new IllegalArgumentException(
                    operator + " requires 'field' to evaluate to type String, but got " + typeName(value));
        }
        return field;
    }

    // ---- array-reducing numeric expressions ----

    // One operand that is an array is reduced element-wise; several operands are reduced as a list.
    // Non-numeric values are ignored, as in the $group accumulators.
    private static List<Number> numericOperands(final Document source, final Object operand) {
        final List<Object> values = new ArrayList<>();
        if (operand instanceof List<?> arguments && arguments.size() != 1) {
            for (final Object argument : arguments) {
                values.add(evaluate(source, argument));
            }
        } else {
            final Object value = evaluate(source, AggregationExpressions.soleExpression(operand, "$sum"));
            if (value instanceof List<?> list) {
                values.addAll(list);
            } else {
                values.add(value);
            }
        }
        final List<Number> numbers = new ArrayList<>(values.size());
        for (final Object value : values) {
            if (value instanceof Number number) {
                numbers.add(number);
            }
        }
        return numbers;
    }

    private static Object sum(final List<Number> numbers) {
        boolean sawLong = false;
        boolean sawDouble = false;
        boolean sawDecimal = false;
        BigDecimal total = BigDecimal.ZERO;
        double floating = 0d;
        for (final Number number : numbers) {
            if (number instanceof Decimal128 || number instanceof BigDecimal) {
                sawDecimal = true;
                total = total.add(AggregationExpressions.toBigDecimal(number));
            } else if (number instanceof Double || number instanceof Float) {
                sawDouble = true;
                floating += number.doubleValue();
            } else {
                sawLong |= number instanceof Long;
                total = total.add(AggregationExpressions.toBigDecimal(number));
            }
        }
        if (sawDecimal) {
            return new Decimal128(total.add(new BigDecimal(Double.toString(floating))));
        }
        if (sawDouble) {
            return floating + total.doubleValue();
        }
        try {
            final long exact = total.longValueExact();
            if (!sawLong && exact >= Integer.MIN_VALUE && exact <= Integer.MAX_VALUE) {
                return (int) exact;
            }
            return exact;
        } catch (final ArithmeticException overflow) {
            return total.doubleValue();
        }
    }

    private static Object average(final List<Number> numbers) {
        if (numbers.isEmpty()) {
            return null;
        }
        boolean sawDecimal = false;
        BigDecimal total = BigDecimal.ZERO;
        for (final Number number : numbers) {
            sawDecimal |= number instanceof Decimal128 || number instanceof BigDecimal;
            total = total.add(number instanceof Double || number instanceof Float
                    ? new BigDecimal(Double.toString(number.doubleValue()))
                    : AggregationExpressions.toBigDecimal(number));
        }
        final BigDecimal mean = total.divide(BigDecimal.valueOf(numbers.size()), java.math.MathContext.DECIMAL128);
        return sawDecimal ? new Decimal128(mean) : mean.doubleValue();
    }

    static Object standardDeviation(final List<Number> numbers, final boolean sample) {
        final int count = numbers.size();
        if (count == 0 || (sample && count < 2)) {
            return null;
        }
        double mean = 0d;
        double squares = 0d;
        int seen = 0;
        // Welford's online algorithm, as the server uses.
        for (final Number number : numbers) {
            final double value = number.doubleValue();
            seen++;
            final double delta = value - mean;
            mean += delta / seen;
            squares += delta * (value - mean);
        }
        return Math.sqrt(squares / (sample ? count - 1 : count));
    }

    // ---- helpers ----

    private static Object evaluate(final Document source, final Object expression) {
        return AggregationExpressions.evaluate(source, expression);
    }

    private static boolean isNullish(final Object value) {
        return value == null || AggregationExpressions.isMissing(value);
    }

    private static String typeName(final Object value) {
        return AggregationExpressions.typeName(value);
    }

    private static List<?> requireList(final Object value, final String messagePrefix) {
        if (!(value instanceof List<?> list)) {
            throw new IllegalArgumentException(messagePrefix + typeName(value));
        }
        return list;
    }

    private static List<Object> copyList(final List<?> items) {
        final List<Object> copy = new ArrayList<>(items.size());
        for (final Object item : items) {
            copy.add(DocumentCopies.copyAny(item));
        }
        return copy;
    }

    static Map<String, Object> definition(
            final Object operand, final String operator, final Set<String> allowed, final Set<String> required) {
        if (!(operand instanceof Map<?, ?> rawDefinition)) {
            throw new IllegalArgumentException(operator + " only supports an object as its argument");
        }
        final Map<String, Object> definition = AggregationExpressions.stringMap(rawDefinition);
        for (final String key : definition.keySet()) {
            if (!allowed.contains(key)) {
                throw new IllegalArgumentException(operator + " found an unknown argument: " + key);
            }
        }
        for (final String key : required) {
            if (!definition.containsKey(key)) {
                throw new IllegalArgumentException("Missing '" + key + "' parameter to " + operator);
            }
        }
        return definition;
    }

    /** Reads an integral number that fits in an int; negative values are allowed. */
    static int readInt(final Object value, final String label) {
        if (!(value instanceof Number number) || !AggregationExpressions.isIntegral(number)) {
            throw new IllegalArgumentException(label + " must be represented as a 32-bit integral value: "
                    + typeName(value));
        }
        final long exact;
        try {
            exact = AggregationExpressions.integralLong(number);
        } catch (final ArithmeticException exception) {
            throw new IllegalArgumentException(label + " must be represented as a 32-bit integral value");
        }
        if (exact < Integer.MIN_VALUE || exact > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(label + " must be represented as a 32-bit integral value");
        }
        return (int) exact;
    }
}
