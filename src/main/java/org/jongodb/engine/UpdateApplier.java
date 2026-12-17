package org.jongodb.engine;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.bson.BsonRegularExpression;
import org.bson.BsonTimestamp;
import org.bson.Document;

/** Parses update documents and applies them; {@link UpdateTree} resolves the paths for every operator. */
final class UpdateApplier {
    private static final Pattern ARRAY_FILTER_IDENTIFIER = Pattern.compile("[a-z][a-zA-Z0-9]*");
    private static final Set<String> PUSH_CLAUSES = Set.of("$each", "$position", "$slice", "$sort");
    private static final Set<String> LOGICAL_OPERATORS = Set.of("$and", "$or", "$nor");
    private static final UpdateTree.Modifier NOTHING = (target, context) -> false;

    private UpdateApplier() {}

    static ParsedUpdate parse(final Document update) {
        return parse(update, List.of());
    }

    static ParsedUpdate parse(final Document update, final List<Document> arrayFilters) {
        return parse(update, arrayFilters, CollationSupport.Config.simple());
    }

    static ParsedUpdate parse(
            final Document update, final List<Document> arrayFilters, final CollationSupport.Config collation) {
        Objects.requireNonNull(update, "update");
        final Map<String, Predicate<Object>> elementFilters = parseArrayFilters(arrayFilters, collation);

        if (update.isEmpty() || !update.keySet().iterator().next().startsWith("$")) {
            for (final String field : update.keySet()) {
                if (field.startsWith("$")) {
                    throw UpdateException.dollarPrefixedFieldName("The dollar ($) prefixed field '" + field + "' in '"
                            + field + "' is not allowed in the context of an update's replacement document. Consider"
                            + " using an aggregation pipeline with $replaceWith.");
                }
            }
            return new ParsedUpdate(null, update, elementFilters, collation);
        }

        final UpdateTree tree = new UpdateTree();
        final Set<String> unusedFilters = new HashSet<>(elementFilters.keySet());
        for (final Map.Entry<String, Object> entry : update.entrySet()) {
            final String operator = entry.getKey();
            if (!isUpdateOperator(operator)) {
                throw UpdateException.failedToParse("Unknown modifier: " + operator
                        + ". Expected a valid update modifier or pipeline-style update specified as an array");
            }
            if (!(entry.getValue() instanceof Map<?, ?> definition)) {
                throw UpdateException.failedToParse("Modifiers operate on fields but we found type "
                        + typeName(entry.getValue()) + " instead. For example: {$mod: {<field>: ...}} not {"
                        + operator + ": " + UpdateTree.describe(entry.getValue()) + "}");
            }
            for (final Map.Entry<?, ?> field : definition.entrySet()) {
                final String path = (String) field.getKey();
                final String[] segments = UpdateTree.parsePath(path);
                if ("$rename".equals(operator)) {
                    addRename(tree, path, segments, field.getValue());
                    continue;
                }
                requireFilters(path, segments, elementFilters, unusedFilters);
                tree.add(path, segments, parseModifier(operator, path, field.getValue()));
            }
        }
        if (!unusedFilters.isEmpty()) {
            throw UpdateException.failedToParse("The array filter for identifier '" + unusedFilters.iterator().next()
                    + "' was not used in the update " + UpdateTree.describe(update));
        }
        return new ParsedUpdate(tree, null, elementFilters, collation);
    }

    /** Applies an update to an existing document; returns whether the server would report it as modified. */
    static boolean apply(final Document document, final ParsedUpdate update) {
        return apply(document, update, null, false);
    }

    static boolean apply(final Document document, final ParsedUpdate update, final String matchedIndex) {
        return apply(document, update, matchedIndex, false);
    }

    static boolean applyForUpsertInsert(final Document document, final ParsedUpdate update) {
        return apply(document, update, null, true);
    }

    private static boolean apply(
            final Document document, final ParsedUpdate update, final String matchedIndex, final boolean insert) {
        Objects.requireNonNull(document, "document");
        Objects.requireNonNull(update, "update");
        if (update.replacementStyle()) {
            return applyReplacement(document, update.replacement);
        }

        final UpdateTree.Context context =
                new UpdateTree.Context(matchedIndex, update.elementFilters, insert, update.collation);
        if (!update.tree.touches("_id") || !document.containsKey("_id")) {
            return update.tree.apply(document, context);
        }
        final Object id = DocumentCopies.copyAny(document.get("_id"));
        final boolean modified = update.tree.apply(document, context);
        if (!document.containsKey("_id") || !identical(id, document.get("_id"))) {
            throw immutableId();
        }
        return modified;
    }

    private static UpdateException immutableId() {
        return UpdateException.immutableField(
                "Performing an update on the path '_id' would modify the immutable field '_id'");
    }

    private static boolean applyReplacement(final Document document, final Document replacement) {
        final Document next = new Document();
        if (replacement.containsKey("_id")) {
            final Object id = replacement.get("_id");
            // Numbers of another type are the same _id, and the replacement's type wins.
            if (document.containsKey("_id") && !MongoValueComparator.equals(document.get("_id"), id)) {
                throw UpdateException.immutableField("After applying the update, the (immutable) field '_id' was found"
                        + " to have been altered to _id: " + UpdateTree.describe(id));
            }
            next.put("_id", DocumentCopies.copyAny(id));
        } else if (document.containsKey("_id")) {
            next.put("_id", document.get("_id"));
        }
        for (final Map.Entry<String, Object> field : replacement.entrySet()) {
            if (!"_id".equals(field.getKey())) {
                next.put(field.getKey(), DocumentCopies.copyAny(field.getValue()));
            }
        }
        // The server compares with the replacement as sent, so one without a leading _id always counts as a change.
        if (!replacement.isEmpty()
                && "_id".equals(replacement.keySet().iterator().next())
                && identical(document, next)) {
            return false;
        }
        document.clear();
        document.putAll(next);
        return true;
    }

    private static Map<String, Predicate<Object>> parseArrayFilters(
            final List<Document> arrayFilters, final CollationSupport.Config collation) {
        if (arrayFilters == null || arrayFilters.isEmpty()) {
            return Map.of();
        }
        final Map<String, Predicate<Object>> filters = new HashMap<>();
        for (final Document filter : arrayFilters) {
            final String identifier = arrayFilterIdentifier(filter, null);
            if (identifier == null) {
                throw UpdateException.failedToParse(
                        "Cannot use an expression without a top-level field name in arrayFilters");
            }
            if (!ARRAY_FILTER_IDENTIFIER.matcher(identifier).matches()) {
                throw UpdateException.badValue("Error parsing array filter :: caused by :: The top-level field name"
                        + " must be an alphanumeric string beginning with a lowercase letter, found '" + identifier
                        + "'");
            }
            rejectInvalidCondition(filter);
            final Predicate<Object> condition =
                    element -> QueryMatcher.matches(new Document(identifier, element), filter, collation);
            if (filters.put(identifier, condition) != null) {
                throw UpdateException.failedToParse(
                        "Found multiple array filters with the same top-level field name " + identifier);
            }
        }
        return filters;
    }

    // The matcher checks operators as it evaluates them; this makes a bad one fail even when no element is tested.
    private static void rejectInvalidCondition(final Document filter) {
        QueryMatcher.matches(new Document(), filter);
    }

    private static String arrayFilterIdentifier(final Map<?, ?> filter, final String known) {
        String identifier = known;
        for (final Map.Entry<?, ?> entry : filter.entrySet()) {
            final String key = (String) entry.getKey();
            if (LOGICAL_OPERATORS.contains(key) && entry.getValue() instanceof List<?> clauses) {
                for (final Object clause : clauses) {
                    if (clause instanceof Map<?, ?> clauseMap) {
                        identifier = arrayFilterIdentifier(clauseMap, identifier);
                    }
                }
                continue;
            }
            if ("$expr".equals(key)) {
                throw UpdateException.queryFeatureNotAllowed(
                        "Error parsing array filter :: caused by :: $expr is not allowed in this context");
            }
            final int dot = key.indexOf('.');
            final String field = dot < 0 ? key : key.substring(0, dot);
            if (identifier != null && !identifier.equals(field)) {
                throw UpdateException.failedToParse("Error parsing array filter :: caused by :: Expected a single"
                        + " top-level field name, found '" + identifier + "' and '" + field + "'");
            }
            identifier = field;
        }
        return identifier;
    }

    private static void requireFilters(
            final String path,
            final String[] segments,
            final Map<String, Predicate<Object>> filters,
            final Set<String> unusedFilters) {
        for (final String segment : segments) {
            if (!UpdateTree.isArrayFilter(segment)) {
                continue;
            }
            final String identifier = UpdateTree.arrayFilterIdentifier(segment);
            if (!identifier.isEmpty() && !filters.containsKey(identifier)) {
                throw UpdateException.badValue(
                        "No array filter found for identifier '" + identifier + "' in path '" + path + "'");
            }
            unusedFilters.remove(identifier);
        }
    }

    private static boolean isUpdateOperator(final String operator) {
        return switch (operator) {
            case "$set", "$setOnInsert", "$unset", "$inc", "$mul", "$min", "$max", "$rename", "$currentDate", "$push",
                    "$addToSet", "$pull", "$pullAll", "$pop", "$bit" -> true;
            default -> false;
        };
    }

    private static UpdateTree.Modifier parseModifier(final String operator, final String path, final Object argument) {
        return switch (operator) {
            case "$set" -> (target, context) -> set(target, argument);
            case "$setOnInsert" -> (target, context) -> context.insert() && set(target, argument);
            case "$unset" -> (target, context) -> unset(target);
            case "$inc", "$mul" -> parseArithmetic(operator, path, argument);
            case "$min", "$max" -> {
                final int sign = "$max".equals(operator) ? 1 : -1;
                yield (target, context) -> !(target.exists()
                                && sign * MongoValueComparator.compare(argument, target.value(), context.collation())
                                        <= 0)
                        && write(target, DocumentCopies.copyAny(argument));
            }
            case "$currentDate" -> parseCurrentDate(argument);
            case "$push" -> parsePush(argument);
            case "$addToSet" -> parseAddToSet(argument);
            case "$pull" -> parsePull(argument);
            case "$pullAll" -> {
                if (!(argument instanceof List<?> values)) {
                    throw UpdateException.badValue(
                            "$pullAll requires an array argument but was given a " + typeName(argument));
                }
                yield (target, context) ->
                        removeElements(target, element -> contains(values, element, context.collation()));
            }
            case "$pop" -> parsePop(path, argument);
            case "$bit" -> parseBit(argument);
            default -> throw new IllegalStateException("unhandled update operator: " + operator);
        };
    }

    private static boolean set(final UpdateTree.Target target, final Object value) {
        return !(target.exists() && identical(target.value(), value)) && write(target, DocumentCopies.copyAny(value));
    }

    private static boolean write(final UpdateTree.Target target, final Object value) {
        target.set(value);
        return true;
    }

    private static boolean unset(final UpdateTree.Target target) {
        if (!target.exists()) {
            return false;
        }
        target.remove();
        return true;
    }

    private static UpdateTree.Modifier parseArithmetic(
            final String operator, final String path, final Object argument) {
        final boolean multiply = "$mul".equals(operator);
        if (!(argument instanceof Number operand)) {
            throw UpdateException.typeMismatch("Cannot " + (multiply ? "multiply" : "increment")
                    + " with non-numeric argument: {" + path + ": " + UpdateTree.describe(argument) + "}");
        }
        return (target, context) -> {
            if (!target.exists()) {
                return write(target, multiply ? BsonNumbers.multiply(0, operand) : operand);
            }
            if (!(target.value() instanceof Number current)) {
                throw UpdateException.typeMismatch("Cannot apply " + operator + " to a value of non-numeric type. {"
                        + target.describeDocumentId() + "} has the field '" + target.path() + "' of non-numeric type "
                        + typeName(target.value()));
            }
            final Number result =
                    multiply ? BsonNumbers.multiply(current, operand) : BsonNumbers.add(current, operand);
            // Integer arithmetic that leaves the long range is an error in an update, not a switch to double.
            if (result instanceof Double && !isFractional(current) && !isFractional(operand)) {
                throw UpdateException.badValue("Failed to apply " + operator + " operations to current value ("
                        + current + ") for document {" + target.describeDocumentId() + "}");
            }
            return !identical(current, result) && write(target, result);
        };
    }

    private static boolean isFractional(final Number value) {
        return BsonNumbers.isFloating(value) || BsonNumbers.isDecimal(value);
    }

    private static UpdateTree.Modifier parseBit(final Object argument) {
        if (!(argument instanceof Map<?, ?> operations)) {
            throw UpdateException.badValue("The $bit modifier is not compatible with a " + typeName(argument)
                    + ". You must pass in an embedded document: {$bit: {field: {and/or/xor: #}}");
        }
        if (operations.isEmpty()) {
            throw UpdateException.badValue("You must pass in at least one bitwise operation. The format is: {$bit:"
                    + " {field: {and/or/xor: #}}");
        }
        for (final Map.Entry<?, ?> operation : operations.entrySet()) {
            if (!Set.of("and", "or", "xor").contains(operation.getKey())) {
                throw UpdateException.badValue("The $bit modifier only supports 'and', 'or', and 'xor', not '"
                        + operation.getKey() + "' which is an unknown operator");
            }
            if (!isInteger(operation.getValue())) {
                throw UpdateException.badValue("The $bit modifier field must be an Integer(32/64 bit); a '"
                        + typeName(operation.getValue()) + "' is not supported here");
            }
        }
        return (target, context) -> {
            final boolean exists = target.exists();
            final Object current = exists ? target.value() : 0;
            if (!isInteger(current)) {
                throw UpdateException.badValue("Cannot apply $bit to a value of non-integral type."
                        + target.describeDocumentId() + " has the field " + target.path() + " of non-integer type "
                        + typeName(current));
            }
            long bits = ((Number) current).longValue();
            boolean wide = current instanceof Long;
            for (final Map.Entry<?, ?> operation : operations.entrySet()) {
                final long mask = ((Number) operation.getValue()).longValue();
                wide |= operation.getValue() instanceof Long;
                bits = switch ((String) operation.getKey()) {
                    case "and" -> bits & mask;
                    case "or" -> bits | mask;
                    default -> bits ^ mask;
                };
            }
            final Object result = wide ? (Object) bits : (Object) (int) bits;
            return !(exists && identical(current, result)) && write(target, result);
        };
    }

    private static boolean isInteger(final Object value) {
        return value instanceof Integer || value instanceof Long;
    }

    private static UpdateTree.Modifier parseCurrentDate(final Object argument) {
        final boolean timestamp;
        if (argument instanceof Boolean) {
            timestamp = false;
        } else if (argument instanceof Map<?, ?> options) {
            for (final Object option : options.keySet()) {
                if (!"$type".equals(option)) {
                    throw UpdateException.badValue("Unrecognized $currentDate option: " + option);
                }
            }
            timestamp = "timestamp".equals(options.get("$type"));
            if (!timestamp && !"date".equals(options.get("$type"))) {
                throw UpdateException.badValue("The '$type' string field is required to be 'date' or 'timestamp':"
                        + " {$currentDate: {field : {$type: 'date'}}}");
            }
        } else {
            throw UpdateException.badValue(typeName(argument) + " is not valid type for $currentDate. Please use a"
                    + " boolean ('true') or a $type expression ({$type: 'timestamp/date'}).");
        }
        return (target, context) -> {
            final long now = System.currentTimeMillis();
            return write(target, timestamp ? new BsonTimestamp((int) (now / 1000), 1) : new Date(now));
        };
    }

    private static void addRename(
            final UpdateTree tree, final String source, final String[] sourceSegments, final Object argument) {
        if (!(argument instanceof String destination)) {
            throw UpdateException.badValue("The 'to' field for $rename must be a string: " + source + ": "
                    + UpdateTree.describe(argument));
        }
        tree.add(source, sourceSegments, NOTHING);
        final String[] destinationSegments = UpdateTree.parsePath(destination);
        if (UpdateTree.isDynamic(sourceSegments)) {
            throw UpdateException.badValue("The source field for $rename may not be dynamic: " + source);
        }
        if (UpdateTree.isDynamic(destinationSegments)) {
            throw UpdateException.badValue("The destination field for $rename may not be dynamic: " + destination);
        }
        if (source.equals(destination)) {
            throw UpdateException.badValue("The source and target field for $rename must differ: " + source + ": \""
                    + destination + "\"");
        }
        if (source.startsWith(destination + ".") || destination.startsWith(source + ".")) {
            throw UpdateException.badValue("The source and target field for $rename must not be on the same path: "
                    + source + ": \"" + destination + "\"");
        }
        tree.add(destination, destinationSegments, (target, context) -> rename(target, source, sourceSegments));
    }

    private static boolean rename(
            final UpdateTree.Target destination, final String sourcePath, final String[] sourceSegments) {
        UpdateTree.Target source = destination.root();
        for (final String segment : sourceSegments) {
            final UpdateTree.Target child = source.child(segment);
            if (!child.exists()) {
                final Object container = source.value();
                if (source.exists()
                        && !(container instanceof Map<?, ?>)
                        && !(container instanceof List<?> && UpdateTree.arrayIndex(segment) >= 0)) {
                    throw UpdateException.pathNotViable("cannot use the part (" + lastSegment(source) + " of "
                            + sourcePath + ") to traverse the element ({" + source.describe() + "})");
                }
                return false;
            }
            source = child;
        }
        rejectArrayAncestor("source", source);
        rejectArrayAncestor("destination", destination);
        final Object value = source.value();
        if ("_id".equals(destination.path()) && destination.exists()) {
            throw immutableId();
        }
        destination.set(value);
        source.remove();
        return true;
    }

    private static String lastSegment(final UpdateTree.Target target) {
        final String path = target.path();
        return path.substring(path.lastIndexOf('.') + 1);
    }

    private static void rejectArrayAncestor(final String role, final UpdateTree.Target target) {
        for (UpdateTree.Target ancestor = target.parent(); ancestor != null; ancestor = ancestor.parent()) {
            if (ancestor.value() instanceof List<?>) {
                throw UpdateException.badValue("The " + role + " field cannot be an array element, '" + target.path()
                        + "' in doc with " + target.describeDocumentId() + " has an array field called '"
                        + lastSegment(ancestor) + "'");
            }
        }
    }

    private static UpdateTree.Modifier parsePush(final Object argument) {
        if (!(argument instanceof Map<?, ?> clauses) || !clauses.containsKey("$each")) {
            final PushSpec single = new PushSpec(Collections.singletonList(argument), null, null, null);
            return (target, context) -> push(target, single, context.collation());
        }
        for (final Object clause : clauses.keySet()) {
            if (!PUSH_CLAUSES.contains(clause)) {
                throw UpdateException.badValue("Unrecognized clause in $push: " + clause);
            }
        }
        if (!(clauses.get("$each") instanceof List<?> values)) {
            throw UpdateException.badValue("The argument to $each in $push must be an array but it was of type: "
                    + typeName(clauses.get("$each")));
        }
        final PushSpec spec = new PushSpec(
                values,
                pushInteger(clauses, "$position"),
                pushInteger(clauses, "$slice"),
                clauses.containsKey("$sort") ? parsePushSort(clauses.get("$sort")) : null);
        return (target, context) -> push(target, spec, context.collation());
    }

    private static Integer pushInteger(final Map<?, ?> clauses, final String clause) {
        if (!clauses.containsKey(clause)) {
            return null;
        }
        final Object value = clauses.get(clause);
        if (!(value instanceof Number number)
                || !BsonNumbers.isFinite(number)
                || BsonNumbers.toDouble(number) != Math.rint(BsonNumbers.toDouble(number))) {
            throw UpdateException.badValue("The value for " + clause
                    + " must be an integer value but was given type: " + typeName(value));
        }
        return (int) Math.max(Integer.MIN_VALUE, Math.min(Integer.MAX_VALUE, (long) BsonNumbers.toDouble(number)));
    }

    /** Sort directions by field path; the empty path stands for the whole element. */
    private static Map<String, Integer> parsePushSort(final Object sort) {
        if (sort instanceof Number) {
            return Map.of("", sortDirection(sort, "The $sort element value must be either 1 or -1"));
        }
        if (!(sort instanceof Map<?, ?> pattern)) {
            throw UpdateException.badValue("The $sort is invalid: use 1/-1 to sort the whole element, or"
                    + " {field:1/-1} to sort embedded fields");
        }
        if (pattern.isEmpty()) {
            throw UpdateException.badValue("The sort pattern is empty when it should be a set of fields.");
        }
        final Map<String, Integer> directions = new LinkedHashMap<>();
        for (final Map.Entry<?, ?> field : pattern.entrySet()) {
            final String path = (String) field.getKey();
            if (path.isEmpty()) {
                throw UpdateException.badValue("The sort field cannot be empty");
            }
            if (path.startsWith(".") || path.endsWith(".") || path.contains("..")) {
                throw UpdateException.badValue("The sort field is a dotted field but has an empty part: " + path);
            }
            directions.put(path, sortDirection(field.getValue(), "The sort element value must be either 1 or -1"));
        }
        return directions;
    }

    private static int sortDirection(final Object value, final String message) {
        if (!(value instanceof Number number) || Math.abs(BsonNumbers.toDouble(number)) != 1d) {
            throw UpdateException.badValue(message);
        }
        return (int) BsonNumbers.toDouble(number);
    }

    private static boolean push(
            final UpdateTree.Target target, final PushSpec spec, final CollationSupport.Config collation) {
        final boolean exists = target.exists();
        final List<Object> list;
        if (!exists) {
            list = new ArrayList<>(spec.values().size());
        } else if (target.value() instanceof List<?> current) {
            list = new ArrayList<>(current);
        } else {
            throw UpdateException.badValue("The field '" + target.path() + "' must be an array but is of type "
                    + typeName(target.value()) + " in document {" + target.describeDocumentId() + "}");
        }

        final int size = list.size();
        final int index = spec.position() == null
                ? size
                : spec.position() >= 0 ? Math.min(spec.position(), size) : Math.max(size + spec.position(), 0);
        final List<Object> added = new ArrayList<>(spec.values().size());
        for (final Object value : spec.values()) {
            added.add(DocumentCopies.copyAny(value));
        }
        list.addAll(index, added);
        if (spec.sort() != null) {
            list.sort(elementOrder(spec.sort(), collation));
        }
        final int length = list.size();
        if (spec.slice() != null) {
            final int slice = spec.slice();
            if (slice >= 0 && slice < length) {
                list.subList(slice, length).clear();
            } else if (slice < 0 && -(long) slice < length) {
                list.subList(0, length + slice).clear();
            }
        }
        if (exists && added.isEmpty() && spec.sort() == null && list.size() == length) {
            return false;
        }
        return write(target, list);
    }

    private static Comparator<Object> elementOrder(
            final Map<String, Integer> directions, final CollationSupport.Config collation) {
        return (left, right) -> {
            for (final Map.Entry<String, Integer> direction : directions.entrySet()) {
                final String path = direction.getKey();
                final int order = path.isEmpty()
                        ? MongoValueComparator.compare(left, right, collation)
                        : MongoValueComparator.compare(sortKey(left, path), sortKey(right, path), collation);
                if (order != 0) {
                    return order * direction.getValue();
                }
            }
            return 0;
        };
    }

    // An element that is not a document, or a path through an array without an index, sorts as null.
    private static Object sortKey(final Object element, final String path) {
        if (!(element instanceof Document document)) {
            return null;
        }
        UpdateTree.Target target = new UpdateTree.Target(document);
        for (final String segment : path.split("\\.")) {
            target = target.child(segment);
        }
        return target.exists() ? target.value() : null;
    }

    private static UpdateTree.Modifier parseAddToSet(final Object argument) {
        final List<?> values;
        if (argument instanceof Map<?, ?> clauses
                && !clauses.isEmpty()
                && "$each".equals(clauses.keySet().iterator().next())) {
            if (!(clauses.get("$each") instanceof List<?> each)) {
                throw UpdateException.typeMismatch("The argument to $each in $addToSet must be an array but it was of"
                        + " type " + typeName(clauses.get("$each")));
            }
            if (clauses.size() > 1) {
                throw UpdateException.badValue(
                        "Found unexpected fields after $each in $addToSet: " + UpdateTree.describe(argument));
            }
            values = each;
        } else {
            values = Collections.singletonList(argument);
        }
        return (target, context) -> addToSet(target, values, context.collation());
    }

    private static boolean addToSet(
            final UpdateTree.Target target, final List<?> values, final CollationSupport.Config collation) {
        final boolean exists = target.exists();
        if (exists && !(target.value() instanceof List<?>)) {
            throw UpdateException.badValue("Cannot apply $addToSet to non-array field. Field named '"
                    + lastSegment(target) + "' has non-array type " + typeName(target.value()));
        }
        final List<Object> list = exists ? new ArrayList<>((List<?>) target.value()) : new ArrayList<>();
        final int size = list.size();
        for (final Object value : values) {
            if (!contains(list, value, collation)) {
                list.add(DocumentCopies.copyAny(value));
            }
        }
        return !(exists && list.size() == size) && write(target, list);
    }

    private static boolean contains(
            final List<?> values, final Object candidate, final CollationSupport.Config collation) {
        for (final Object value : values) {
            if (MongoValueComparator.compare(value, candidate, collation) == 0) {
                return true;
            }
        }
        return false;
    }

    private static UpdateTree.Modifier parsePull(final Object argument) {
        if (argument instanceof BsonRegularExpression || argument instanceof Pattern) {
            return pullMatching(new Document("v", argument));
        }
        if (!(argument instanceof Map<?, ?> condition)) {
            final List<Object> value = Collections.singletonList(argument);
            return (target, context) ->
                    removeElements(target, element -> contains(value, element, context.collation()));
        }
        final String first = condition.isEmpty() ? "" : (String) condition.keySet().iterator().next();
        if (first.startsWith("$") && !LOGICAL_OPERATORS.contains(first)) {
            if ("$not".equals(first)) {
                throw UpdateException.badValue("unknown top level operator: $not. If you are trying to negate an"
                        + " entire expression, use $nor.");
            }
            for (final Object operator : condition.keySet()) {
                if (!((String) operator).startsWith("$")) {
                    throw UpdateException.badValue("unknown operator: " + operator);
                }
            }
            return pullMatching(new Document("v", argument));
        }
        final Document filter = new Document(UpdateTree.asFields(condition));
        rejectInvalidCondition(filter);
        return (target, context) -> removeElements(
                target,
                element -> element instanceof Document document
                        && QueryMatcher.matches(document, filter, context.collation()));
    }

    private static UpdateTree.Modifier pullMatching(final Document filter) {
        rejectInvalidCondition(filter);
        return (target, context) -> removeElements(
                target, element -> QueryMatcher.matches(new Document("v", element), filter, context.collation()));
    }

    private static boolean removeElements(final UpdateTree.Target target, final Predicate<Object> condition) {
        if (!target.exists()) {
            target.requireViable(target.path());
            return false;
        }
        if (!(target.value() instanceof List<?> current)) {
            throw UpdateException.badValue("Cannot apply $pull to a non-array value");
        }
        final List<Object> kept = new ArrayList<>(current);
        return kept.removeIf(condition) && write(target, kept);
    }

    private static UpdateTree.Modifier parsePop(final String path, final Object argument) {
        if (!(argument instanceof Number number)) {
            throw UpdateException.failedToParse(
                    "Expected a number in: " + path + ": " + UpdateTree.describe(argument));
        }
        final double end = BsonNumbers.toDouble(number);
        if (end != 1d && end != -1d) {
            throw UpdateException.failedToParse("$pop expects 1 or -1, found: " + number);
        }
        return (target, context) -> {
            if (!target.exists()) {
                target.requireViable(target.path());
                return false;
            }
            if (!(target.value() instanceof List<?> current)) {
                throw UpdateException.typeMismatch("Path '" + target.path()
                        + "' contains an element of non-array type '" + typeName(target.value()) + "'");
            }
            if (current.isEmpty()) {
                return false;
            }
            return write(
                    target,
                    new ArrayList<>(end > 0
                            ? current.subList(0, current.size() - 1)
                            : current.subList(1, current.size())));
        };
    }

    /** Same BSON: field order and number types count, unlike {@link MongoValueComparator#equals}. */
    static boolean identical(final Object left, final Object right) {
        if (left instanceof Map<?, ?> leftMap && right instanceof Map<?, ?> rightMap) {
            if (leftMap.size() != rightMap.size()) {
                return false;
            }
            final Iterator<? extends Map.Entry<?, ?>> rightEntries = rightMap.entrySet().iterator();
            for (final Map.Entry<?, ?> entry : leftMap.entrySet()) {
                final Map.Entry<?, ?> other = rightEntries.next();
                if (!entry.getKey().equals(other.getKey()) || !identical(entry.getValue(), other.getValue())) {
                    return false;
                }
            }
            return true;
        }
        if (left instanceof List<?> leftList && right instanceof List<?> rightList) {
            if (leftList.size() != rightList.size()) {
                return false;
            }
            final Iterator<?> rightItems = rightList.iterator();
            for (final Object item : leftList) {
                if (!identical(item, rightItems.next())) {
                    return false;
                }
            }
            return true;
        }
        return Objects.deepEquals(left, right);
    }

    private static String typeName(final Object value) {
        return AggregationExpressions.typeName(value);
    }

    private record PushSpec(List<?> values, Integer position, Integer slice, Map<String, Integer> sort) {}

    /** Either an operator tree or a replacement document. */
    static final class ParsedUpdate {
        private final UpdateTree tree;
        private final Document replacement;
        private final Map<String, Predicate<Object>> elementFilters;
        private final CollationSupport.Config collation;

        private ParsedUpdate(
                final UpdateTree tree,
                final Document replacement,
                final Map<String, Predicate<Object>> elementFilters,
                final CollationSupport.Config collation) {
            this.tree = tree;
            this.replacement = replacement;
            this.elementFilters = elementFilters;
            this.collation = collation;
        }

        boolean replacementStyle() {
            return replacement != null;
        }

        /** Whether a path uses {@code $}, so that the matched array index has to be found. */
        boolean positional() {
            return tree != null && tree.hasPositional();
        }
    }
}
