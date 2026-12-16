package org.jongodb.engine;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.bson.BsonDbPointer;
import org.bson.BsonRegularExpression;
import org.bson.BsonTimestamp;
import org.bson.BsonUndefined;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;

/** BSON type aliases and numeric codes shared by {@code $type} and {@code $jsonSchema}. */
final class BsonTypeNames {
    static final String NUMBER = "number";

    private static final Map<String, Integer> CODES = Map.ofEntries(
            Map.entry("double", 1),
            Map.entry("string", 2),
            Map.entry("object", 3),
            Map.entry("array", 4),
            Map.entry("binData", 5),
            Map.entry("undefined", 6),
            Map.entry("objectId", 7),
            Map.entry("bool", 8),
            Map.entry("date", 9),
            Map.entry("null", 10),
            Map.entry("regex", 11),
            Map.entry("dbPointer", 12),
            Map.entry("javascript", 13),
            Map.entry("symbol", 14),
            Map.entry("javascriptWithScope", 15),
            Map.entry("int", 16),
            Map.entry("timestamp", 17),
            Map.entry("long", 18),
            Map.entry("decimal", 19),
            Map.entry("minKey", -1),
            Map.entry("maxKey", 127));

    private BsonTypeNames() {}

    static boolean isAlias(final String alias) {
        return NUMBER.equals(alias) || CODES.containsKey(alias);
    }

    static boolean isCode(final int code) {
        return CODES.containsValue(code);
    }

    static boolean matches(final Object value, final String alias) {
        return NUMBER.equals(alias) ? value instanceof Number : matches(value, CODES.get(alias));
    }

    static boolean matches(final Object value, final int code) {
        return codeOf(value) == code;
    }

    /** Name used in error messages; falls back to the Java type for values that have no BSON type. */
    static String nameOf(final Object value) {
        final int code = codeOf(value);
        for (final Map.Entry<String, Integer> entry : CODES.entrySet()) {
            if (entry.getValue() == code) {
                return entry.getKey();
            }
        }
        return value.getClass().getSimpleName();
    }

    private static int codeOf(final Object value) {
        if (value == null) {
            return 10;
        }
        if (value instanceof Double || value instanceof Float) {
            return 1;
        }
        if (value instanceof String) {
            return 2;
        }
        if (value instanceof List<?>) {
            return 4;
        }
        if (value instanceof Map<?, ?>) {
            return 3;
        }
        if (value instanceof Binary || value instanceof byte[]) {
            return 5;
        }
        if (value instanceof BsonUndefined) {
            return 6;
        }
        if (value instanceof ObjectId) {
            return 7;
        }
        if (value instanceof Boolean) {
            return 8;
        }
        if (value instanceof Date || value instanceof Instant) {
            return 9;
        }
        if (value instanceof Pattern || value instanceof BsonRegularExpression) {
            return 11;
        }
        if (value instanceof BsonDbPointer) {
            return 12;
        }
        if (value instanceof CodeWithScope) {
            return 15;
        }
        if (value instanceof Code) {
            return 13;
        }
        if (value instanceof Symbol) {
            return 14;
        }
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return 16;
        }
        if (value instanceof BsonTimestamp) {
            return 17;
        }
        if (value instanceof Long || value instanceof BigInteger) {
            return 18;
        }
        if (value instanceof Decimal128 || value instanceof BigDecimal) {
            return 19;
        }
        if (value instanceof MinKey) {
            return -1;
        }
        if (value instanceof MaxKey) {
            return 127;
        }
        return 0;
    }
}
