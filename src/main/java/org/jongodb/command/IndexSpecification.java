package org.jongodb.command;

import java.util.Map;
import java.util.Set;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNumber;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.jongodb.engine.QueryMatcher;

/** One entry of {@code createIndexes}, checked with the server's error codes. */
record IndexSpecification(CommandStore.IndexRequest request, BsonDocument error) {
    private static final Set<String> FIELDS = Set.of(
            "v", "key", "name", "ns", "unique", "sparse", "background", "hidden", "expireAfterSeconds",
            "partialFilterExpression", "collation", "storageEngine", "weights", "default_language",
            "language_override", "textIndexVersion", "2dsphereIndexVersion", "bits", "min", "max", "bucketSize",
            "wildcardProjection", "prepareUnique", "dropDups", "clustered");
    private static final Set<String> TEXT_FIELDS =
            Set.of("weights", "default_language", "language_override", "textIndexVersion");
    private static final Set<String> KEY_TYPES = Set.of("text", "2d", "2dsphere", "hashed");
    private static final Set<String> PARTIAL_FILTER_OPERATORS =
            Set.of("$eq", "$gt", "$gte", "$lt", "$lte", "$in", "$all", "$type", "$exists");
    private static final int CANNOT_CREATE_INDEX = 67;

    static IndexSpecification parse(final BsonDocument spec, final boolean ignoreUnknownFields) {
        final BsonDocument error = validate(spec, ignoreUnknownFields);
        if (error != null) {
            return new IndexSpecification(null, error);
        }
        final BsonValue ttl = spec.get("expireAfterSeconds");
        final BsonValue collation = spec.get("collation");
        final BsonValue locale = collation == null ? null : collation.asDocument().get("locale");
        final boolean simple = locale == null || "simple".equals(locale.asString().getValue());
        return new IndexSpecification(
                new CommandStore.IndexRequest(
                        // However it is named, {_id: 1} is the index every collection already has.
                        isIdKey(spec.getDocument("key")) ? "_id_" : spec.getString("name").getValue(),
                        spec.getDocument("key"),
                        flag(spec, "unique"),
                        flag(spec, "sparse"),
                        spec.containsKey("partialFilterExpression") ? spec.getDocument("partialFilterExpression") : null,
                        simple ? null : collation.asDocument(),
                        ttl == null ? null : ttl.asNumber().longValue(),
                        reportedOptions(spec)),
                null);
    }

    private static BsonDocument validate(final BsonDocument spec, final boolean ignoreUnknownFields) {
        for (final String field : spec.keySet()) {
            if (!ignoreUnknownFields && !FIELDS.contains(field)) {
                return specificationError(
                        spec, 197, "InvalidIndexSpecificationOption",
                        "The field '" + field + "' is not valid for an index specification. Specification: "
                                + spec.toJson());
            }
        }
        for (final String field : new String[] {"key", "name"}) {
            final BsonValue value = spec.get(field);
            if (value == null) {
                return specificationError(
                        spec, 9, "FailedToParse",
                        "The '" + field + "' field is a required property of an index specification");
            }
            final boolean name = "name".equals(field);
            if (name ? !value.isString() : !value.isDocument()) {
                return specificationError(
                        spec, 14, "TypeMismatch",
                        "The field '" + field + "' must be " + (name ? "a string" : "an object") + ", but got "
                                + CommandErrors.typeName(value.getBsonType()));
            }
        }

        final BsonDocument key = spec.getDocument("key");
        final String keyError = keyError(key);
        if (keyError != null) {
            return cannotCreate(spec, keyError);
        }
        final String name = spec.getString("name").getValue();
        if (name.isEmpty()) {
            return cannotCreate(spec, "index name cannot be empty");
        }
        if ("*".equals(name)) {
            return CommandErrors.badValue("The index name '*' is not valid.");
        }
        if ("_id_".equals(name) && !isIdKey(key)) {
            return CommandErrors.badValue("The index name '_id_' is reserved for the _id index, which must have key"
                    + " pattern {_id: 1}, found key: " + key.toJson());
        }

        if (key.size() == 1 && key.containsKey("_id") && key.get("_id").isNumber() && !isIdKey(key)) {
            return CommandErrors.badValue(
                    "The field 'key' for an _id index must be {_id: 1}, but got " + key.toJson());
        }

        for (final String field : new String[] {"unique", "sparse", "background", "hidden"}) {
            final BsonValue value = spec.get(field);
            if (value != null && !value.isBoolean() && !value.isNumber()) {
                return specificationError(
                        spec, 14, "TypeMismatch",
                        "The field '" + field + " has value " + field + ": " + CommandErrors.render(value)
                                + ", which is not convertible to bool");
            }
        }
        if (flag(spec, "unique") && key.containsValue(new BsonString("hashed"))) {
            return CommandErrors.location(
                    16764, "Currently hashed indexes cannot guarantee uniqueness. Use a regular index.");
        }
        if (flag(spec, "unique") && key.keySet().stream().anyMatch(IndexSpecification::isWildcard)
                && !key.containsValue(new BsonString("text"))) {
            return cannotCreate(spec, "Index type 'wildcard' does not support the 'unique' option");
        }
        if (!key.containsValue(new BsonString("text"))) {
            for (final String field : TEXT_FIELDS) {
                if (spec.containsKey(field)) {
                    return cannotCreate(spec, "the field '" + field + "' can only be specified with text indexes");
                }
            }
        }

        final BsonDocument collationError = CrudCommandOptionValidator.validateCollation(spec, "collation");
        if (collationError != null) {
            return collationError;
        }
        final BsonDocument ttlError = validateTtl(spec, key);
        return ttlError != null ? ttlError : validatePartialFilter(spec);
    }

    private static String keyError(final BsonDocument key) {
        if (key.isEmpty()) {
            return "Index keys cannot be empty.";
        }
        for (final Map.Entry<String, BsonValue> entry : key.entrySet()) {
            final String field = entry.getKey();
            final BsonValue value = entry.getValue();
            if (value.isNumber()) {
                final double direction = value.asNumber().doubleValue();
                if (direction == 0 || Double.isNaN(direction)) {
                    return "Values in the index key pattern cannot be " + (direction == 0 ? "0." : "NaN.");
                }
            } else if (!value.isString()) {
                return "Values in v:2 index key pattern cannot be of type "
                        + CommandErrors.typeName(value.getBsonType())
                        + ". Only numbers > 0, numbers < 0, and strings are allowed.";
            } else if (!KEY_TYPES.contains(value.asString().getValue())) {
                return "Unknown index plugin '" + value.asString().getValue() + "'";
            }
            if (field.isEmpty()) {
                return "Index keys cannot be an empty field.";
            }
            if (field.startsWith(".") || field.endsWith(".") || field.contains("..")) {
                return "Index keys cannot contain an empty field.";
            }
            if (!isWildcard(field) && (field.startsWith("$") || field.contains(".$"))
                    && !field.endsWith(".$id") && !field.endsWith(".$ref") && !field.endsWith(".$db")) {
                return "Index key contains an illegal field name: field name starts with '$'.";
            }
        }
        return null;
    }

    private static BsonDocument validateTtl(final BsonDocument spec, final BsonDocument key) {
        final BsonValue ttl = spec.get("expireAfterSeconds");
        if (ttl == null) {
            return null;
        }
        if (!ttl.isNumber()) {
            return cannotCreate(
                    spec,
                    "TTL index 'expireAfterSeconds' option must be numeric, but received a type of '"
                            + CommandErrors.typeName(ttl.getBsonType()) + "'");
        }
        final double seconds = ttl.asNumber().doubleValue();
        if (seconds < 0) {
            return cannotCreate(spec, "TTL index 'expireAfterSeconds' option cannot be less than 0");
        }
        if (seconds > Integer.MAX_VALUE) {
            return cannotCreate(
                    spec, "TTL index 'expireAfterSeconds' must be within the range of a 32-bit integer");
        }
        return key.size() == 1
                ? null
                : cannotCreate(spec, "TTL indexes are single-field indexes, compound indexes do not support TTL");
    }

    private static BsonDocument validatePartialFilter(final BsonDocument spec) {
        final BsonValue filter = spec.get("partialFilterExpression");
        if (filter == null) {
            return null;
        }
        if (!filter.isDocument()) {
            return specificationError(
                    spec, 14, "TypeMismatch",
                    "The field 'partialFilterExpression' must be an object, but got "
                            + CommandErrors.typeName(filter.getBsonType()));
        }
        if (flag(spec, "sparse")) {
            return cannotCreate(spec, "cannot mix \"partialFilterExpression\" and \"sparse\" options");
        }
        if (filter.asDocument().containsKey("$expr")) {
            return specificationError(
                    spec, 224, "QueryFeatureNotAllowed", "$expr is not allowed in this context");
        }
        try {
            QueryMatcher.validate(EngineBackedCommandStore.toDocument(filter.asDocument()));
        } catch (final IllegalArgumentException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }
        final String unsupported = unsupportedInPartialFilter(filter.asDocument());
        return unsupported == null
                ? null
                : cannotCreate(spec, "Expression not supported in partial index: " + unsupported);
    }

    private static String unsupportedInPartialFilter(final BsonDocument filter) {
        for (final Map.Entry<String, BsonValue> entry : filter.entrySet()) {
            final String field = entry.getKey();
            final BsonValue value = entry.getValue();
            if ("$and".equals(field) || "$or".equals(field)) {
                for (final BsonValue clause : value.asArray()) {
                    final String unsupported = unsupportedInPartialFilter(clause.asDocument());
                    if (unsupported != null) {
                        return unsupported;
                    }
                }
            } else if (field.startsWith("$")) {
                return field;
            } else if (value.isRegularExpression()) {
                return field + " regex";
            } else if (value.isDocument() && !value.asDocument().isEmpty()
                    && value.asDocument().getFirstKey().startsWith("$")) {
                for (final Map.Entry<String, BsonValue> condition : value.asDocument().entrySet()) {
                    final boolean absent = "$exists".equals(condition.getKey())
                            && !CommandErrors.truthy(condition.getValue());
                    if (absent || !PARTIAL_FILTER_OPERATORS.contains(condition.getKey())) {
                        return absent ? "$not" : condition.getKey();
                    }
                }
            }
        }
        return null;
    }

    /** Options that do not change how jongodb stores or finds documents, as {@code listIndexes} reports them. */
    private static BsonDocument reportedOptions(final BsonDocument spec) {
        final BsonDocument options = new BsonDocument();
        for (final String field : new String[] {"background", "hidden"}) {
            if (spec.containsKey(field) && (flag(spec, field) || "background".equals(field))) {
                options.append(field, BsonBoolean.valueOf(flag(spec, field)));
            }
        }
        for (final String field : new String[] {"wildcardProjection", "storageEngine", "bits", "min", "max"}) {
            if (spec.containsKey(field)) {
                options.append(field, spec.get(field));
            }
        }
        final BsonDocument key = spec.getDocument("key");
        if (key.containsValue(new BsonString("2dsphere"))) {
            options.append("2dsphereIndexVersion", spec.get("2dsphereIndexVersion", new BsonInt32(3)));
        }
        if (key.containsValue(new BsonString("text"))) {
            final BsonDocument weights = new BsonDocument();
            weights.putAll(spec.getDocument("weights", new BsonDocument()));
            key.forEach((field, type) -> {
                if (type.isString()) {
                    weights.putIfAbsent(field, new BsonInt32(1));
                }
            });
            options.append("weights", weights)
                    .append("default_language", spec.get("default_language", new BsonString("english")))
                    .append("language_override", spec.get("language_override", new BsonString("language")))
                    .append("textIndexVersion", spec.get("textIndexVersion", new BsonInt32(3)));
        }
        return options.isEmpty() ? null : options;
    }

    /** The key as {@code listIndexes} shows it: all text fields together are {@code {_fts: "text", _ftsx: 1}}. */
    static BsonDocument reportedKey(final BsonDocument key) {
        if (!key.containsValue(new BsonString("text"))) {
            return key;
        }
        final BsonDocument reported = new BsonDocument();
        key.forEach((field, type) -> {
            if (!type.equals(new BsonString("text"))) {
                reported.append(field, type);
            } else if (!reported.containsKey("_fts")) {
                reported.append("_fts", type).append("_ftsx", new BsonInt32(1));
            }
        });
        return reported;
    }

    private static boolean flag(final BsonDocument spec, final String field) {
        return CommandErrors.truthy(spec.get(field));
    }

    private static boolean isWildcard(final String field) {
        return "$**".equals(field) || field.endsWith(".$**");
    }

    private static boolean isIdKey(final BsonDocument key) {
        return key.size() == 1 && key.get("_id") instanceof BsonNumber direction && direction.doubleValue() == 1;
    }

    private static BsonDocument cannotCreate(final BsonDocument spec, final String reason) {
        return specificationError(spec, CANNOT_CREATE_INDEX, "CannotCreateIndex", reason);
    }

    private static BsonDocument specificationError(
            final BsonDocument spec, final int code, final String codeName, final String reason) {
        return CommandErrors.error(
                "Error in specification " + spec.toJson() + " :: caused by :: " + reason, code, codeName);
    }
}
