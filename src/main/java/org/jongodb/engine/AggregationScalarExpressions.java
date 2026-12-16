package org.jongodb.engine;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.bson.BsonRegularExpression;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

/** Numeric, type-conversion, and string aggregation expressions. */
final class AggregationScalarExpressions {
    private static final Pattern DOUBLE_TEXT =
            Pattern.compile("[-+]?(\\d+\\.?\\d*|\\.\\d+)([eE][-+]?\\d+)?");
    private static final Pattern INTEGER_TEXT = Pattern.compile("[-+]?\\d+");

    private AggregationScalarExpressions() {}

    static Object evaluateOperator(final Document source, final String operator, final Object operand) {
        return switch (operator) {
            case "$abs" -> unaryNumeric(source, operand, operator);
            case "$ceil", "$floor" -> unaryNumeric(source, operand, operator);
            case "$sqrt", "$exp", "$ln", "$log10" -> unaryNumeric(source, operand, operator);
            case "$round" -> evaluateRound(source, operand, "$round", RoundingMode.HALF_EVEN);
            case "$trunc" -> evaluateRound(source, operand, "$trunc", RoundingMode.DOWN);
            case "$mod" -> evaluateMod(source, operand);
            case "$pow" -> evaluatePow(source, operand);
            case "$log" -> evaluateLog(source, operand);
            case "$isNumber" -> evaluate(source, AggregationExpressions.soleExpression(operand, "$isNumber"))
                    instanceof Number number && isBsonNumber(number);
            case "$toInt" -> convertOperand(source, operand, operator, "int");
            case "$toLong" -> convertOperand(source, operand, operator, "long");
            case "$toDouble" -> convertOperand(source, operand, operator, "double");
            case "$toDecimal" -> convertOperand(source, operand, operator, "decimal");
            case "$toBool" -> convertOperand(source, operand, operator, "bool");
            case "$toObjectId" -> convertOperand(source, operand, operator, "objectId");
            case "$toDate" -> convertOperand(source, operand, operator, "date");
            case "$convert" -> evaluateConvert(source, operand);
            case "$regexMatch" -> evaluateRegex(source, operand, "$regexMatch");
            case "$regexFind" -> evaluateRegex(source, operand, "$regexFind");
            case "$regexFindAll" -> evaluateRegex(source, operand, "$regexFindAll");
            case "$replaceOne" -> evaluateReplace(source, operand, "$replaceOne", false);
            case "$replaceAll" -> evaluateReplace(source, operand, "$replaceAll", true);
            case "$indexOfCP" -> evaluateIndexOf(source, operand, "$indexOfCP", false);
            case "$indexOfBytes" -> evaluateIndexOf(source, operand, "$indexOfBytes", true);
            case "$strcasecmp" -> evaluateStrcasecmp(source, operand);
            case "$substr", "$substrBytes" -> evaluateSubstrBytes(source, operand, operator);
            case "$strLenBytes" -> evaluateStrLenBytes(source, operand);
            default -> AggregationExpressions.UNHANDLED;
        };
    }

    // ---- arithmetic ----

    private static Object unaryNumeric(final Document source, final Object operand, final String operator) {
        final Object value = evaluate(source, AggregationExpressions.soleExpression(operand, operator));
        if (isNullish(value)) {
            return null;
        }
        final Number number = requireNumber(value, operator);
        return switch (operator) {
            case "$abs" -> abs(number);
            case "$ceil" -> roundWhole(number, RoundingMode.CEILING);
            case "$floor" -> roundWhole(number, RoundingMode.FLOOR);
            case "$sqrt" -> {
                if (number.doubleValue() < 0 || isNegativeDecimal(number)) {
                    throw new IllegalArgumentException("$sqrt's argument must be greater than or equal to 0");
                }
                yield isDecimal(number) && BsonNumbers.isFinite(number)
                        ? new Decimal128(AggregationExpressions.toBigDecimal(number).sqrt(MathContext.DECIMAL128))
                        : decimalOrDouble(number, Math.sqrt(number.doubleValue()));
            }
            case "$exp" -> decimalOrDouble(number, Math.exp(number.doubleValue()));
            case "$ln" -> {
                if (!(number.doubleValue() > 0) && !Double.isNaN(number.doubleValue())) {
                    throw new IllegalArgumentException("$ln's argument must be a positive number, but is " + number);
                }
                yield decimalOrDouble(number, Math.log(number.doubleValue()));
            }
            case "$log10" -> {
                if (!(number.doubleValue() > 0) && !Double.isNaN(number.doubleValue())) {
                    throw new IllegalArgumentException("$log10's argument must be a positive number, but is " + number);
                }
                yield decimalOrDouble(number, Math.log10(number.doubleValue()));
            }
            default -> throw new IllegalStateException(operator);
        };
    }

    private static Object abs(final Number number) {
        if (number instanceof Integer intValue) {
            return intValue == Integer.MIN_VALUE ? (Object) (-(long) intValue) : (Object) Math.abs(intValue);
        }
        if (number instanceof Long longValue) {
            if (longValue == Long.MIN_VALUE) {
                throw new IllegalArgumentException("can't take $abs of long long min");
            }
            return Math.abs(longValue);
        }
        if (number instanceof Decimal128 decimal) {
            return decimal.isNegative() ? BsonNumbers.negate(decimal) : decimal;
        }
        if (number instanceof BigDecimal decimal) {
            return decimal.abs();
        }
        if (number instanceof Short || number instanceof Byte) {
            return Math.abs(number.intValue());
        }
        return Math.abs(number.doubleValue());
    }

    private static Object roundWhole(final Number number, final RoundingMode mode) {
        if (isWholeType(number)) {
            return number;
        }
        if (number instanceof Decimal128 decimal && !decimal.isFinite()) {
            return Decimal128.NaN;
        }
        if (isDecimal(number)) {
            return rebox(number, AggregationExpressions.toBigDecimal(number).setScale(0, mode));
        }
        final double value = number.doubleValue();
        return mode == RoundingMode.CEILING ? Math.ceil(value) : Math.floor(value);
    }

    private static Object evaluateRound(
            final Document source, final Object operand, final String operator, final RoundingMode mode) {
        final List<?> arguments = operand instanceof List<?> list ? list : java.util.Collections.singletonList(operand);
        if (arguments.isEmpty() || arguments.size() > 2) {
            throw new IllegalArgumentException(operator + " takes 1 or 2 arguments");
        }
        final Object value = evaluate(source, arguments.get(0));
        final Object placeValue = arguments.size() == 2 ? evaluate(source, arguments.get(1)) : 0;
        if (isNullish(value) || isNullish(placeValue)) {
            return null;
        }
        final Number number = requireNumber(value, operator);
        final int place = AggregationArrayExpressions.readInt(placeValue, operator + " place");
        if (place < -20 || place > 100) {
            throw new IllegalArgumentException(
                    "cannot apply " + operator + " with precision value " + place + " value must be in [-20, 100]");
        }
        if (number instanceof Double || number instanceof Float) {
            final double raw = number.doubleValue();
            if (!Double.isFinite(raw)) {
                return raw;
            }
            // The stored binary value decides, not its printed form: 2.675 is below the tie and rounds to 2.67.
            return new BigDecimal(raw).round(MathContext.DECIMAL128).setScale(place, mode).doubleValue();
        }
        if (!BsonNumbers.isFinite(number)) {
            return number;
        }
        final BigDecimal rounded = AggregationExpressions.toBigDecimal(number).setScale(place, mode);
        if (isDecimal(number)) {
            return rebox(number, rounded);
        }
        final BigDecimal whole = rounded.setScale(0, RoundingMode.UNNECESSARY);
        if (number instanceof Long) {
            try {
                return whole.longValueExact();
            } catch (final ArithmeticException overflow) {
                throw new IllegalArgumentException("invalid conversion from Decimal128 result in " + operator);
            }
        }
        try {
            return whole.intValueExact();
        } catch (final ArithmeticException overflow) {
            return whole.longValue();
        }
    }

    private static Object evaluateMod(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$mod", 2, 2);
        final Object left = evaluate(source, arguments.get(0));
        final Object right = evaluate(source, arguments.get(1));
        if (isNullish(left) || isNullish(right)) {
            return null;
        }
        final Number dividend = requireNumber(left, "$mod");
        final Number divisor = requireNumber(right, "$mod");
        if (isDecimal(dividend) || isDecimal(divisor)) {
            if (!BsonNumbers.isFinite(dividend) || BsonNumbers.isNaN(divisor)) {
                return Decimal128.NaN;
            }
            if (!BsonNumbers.isFinite(divisor)) {
                return BsonNumbers.toDecimal128(dividend);
            }
            final BigDecimal divisorValue = exactDecimal(divisor);
            if (divisorValue.signum() == 0) {
                throw new IllegalArgumentException("can't $mod by zero");
            }
            return BsonNumbers.decimal(exactDecimal(dividend).remainder(divisorValue));
        }
        if (isFloating(dividend) || isFloating(divisor)) {
            if (divisor.doubleValue() == 0d) {
                throw new IllegalArgumentException("can't $mod by zero");
            }
            return dividend.doubleValue() % divisor.doubleValue();
        }
        if (divisor.longValue() == 0L) {
            throw new IllegalArgumentException("can't $mod by zero");
        }
        if (dividend instanceof Long || divisor instanceof Long) {
            if (divisor.longValue() == -1L) {
                return 0L;
            }
            return dividend.longValue() % divisor.longValue();
        }
        if (divisor.intValue() == -1) {
            return 0;
        }
        return dividend.intValue() % divisor.intValue();
    }

    private static Object evaluatePow(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$pow", 2, 2);
        final Object left = evaluate(source, arguments.get(0));
        final Object right = evaluate(source, arguments.get(1));
        if (isNullish(left) || isNullish(right)) {
            return null;
        }
        final Number base = requireNumber(left, "$pow");
        final Number exponent = requireNumber(right, "$pow");
        if (isDecimal(base) || isDecimal(exponent)) {
            if (!BsonNumbers.isFinite(base) || !BsonNumbers.isFinite(exponent)) {
                return BsonNumbers.toDecimal128(Math.pow(BsonNumbers.toDouble(base), BsonNumbers.toDouble(exponent)));
            }
            final BigDecimal baseValue = exactDecimal(base);
            final BigDecimal exponentValue = exactDecimal(exponent);
            if (baseValue.signum() == 0 && exponentValue.signum() < 0) {
                throw new IllegalArgumentException("$pow cannot take a base of 0 and a negative exponent");
            }
            if (AggregationExpressions.isIntegral(exponentValue) && exponentValue.signum() >= 0
                    && exponentValue.compareTo(BigDecimal.valueOf(999_999_999)) <= 0) {
                return new Decimal128(baseValue.pow(exponentValue.intValueExact(), MathContext.DECIMAL128));
            }
            return new Decimal128(new BigDecimal(Math.pow(baseValue.doubleValue(), exponentValue.doubleValue()),
                    MathContext.DECIMAL128));
        }
        if (isFloating(base) || isFloating(exponent)) {
            return Math.pow(base.doubleValue(), exponent.doubleValue());
        }
        final long baseValue = base.longValue();
        final long exponentValue = exponent.longValue();
        if (baseValue == 0 && exponentValue < 0) {
            throw new IllegalArgumentException("$pow cannot take a base of 0 and a negative exponent");
        }
        if (exponentValue < 0) {
            if (baseValue == 1) {
                return narrow(1L, base, exponent);
            }
            if (baseValue == -1) {
                return narrow(exponentValue % 2 == 0 ? 1L : -1L, base, exponent);
            }
            return Math.pow(baseValue, exponentValue);
        }
        final BigInteger result = BigInteger.valueOf(baseValue).pow((int) Math.min(exponentValue, Integer.MAX_VALUE));
        if (result.bitLength() < 64) {
            return narrow(result.longValue(), base, exponent);
        }
        return Math.pow(baseValue, exponentValue);
    }

    // Integral results stay int when both operands are ints and the value fits, otherwise long.
    private static Object narrow(final long value, final Number left, final Number right) {
        if (!(left instanceof Long) && !(right instanceof Long)
                && value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
            return (int) value;
        }
        return value;
    }

    private static Object evaluateLog(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$log", 2, 2);
        final Object left = evaluate(source, arguments.get(0));
        final Object right = evaluate(source, arguments.get(1));
        if (isNullish(left) || isNullish(right)) {
            return null;
        }
        final double value = requireNumber(left, "$log").doubleValue();
        final double base = requireNumber(right, "$log").doubleValue();
        if (!(value > 0)) {
            throw new IllegalArgumentException("$log's argument must be a positive number, but is " + left);
        }
        if (!(base > 0) || base == 1d) {
            throw new IllegalArgumentException("$log's base must be a positive number not equal to 1, but is " + right);
        }
        final double result = Math.log(value) / Math.log(base);
        return isDecimal((Number) left) || isDecimal((Number) right) ? decimalOrDouble(new Decimal128(0), result) : result;
    }

    // ---- conversion ----

    private static Object convertOperand(
            final Document source, final Object operand, final String operator, final String target) {
        final Object value = evaluate(source, AggregationExpressions.soleExpression(operand, operator));
        if (isNullish(value)) {
            return null;
        }
        return convert(value, target);
    }

    private static Object evaluateConvert(final Document source, final Object operand) {
        final Map<String, Object> definition = AggregationArrayExpressions.definition(
                operand, "$convert", Set.of("input", "to", "onError", "onNull", "format", "base"), Set.of("input", "to"));
        final Object toValue = evaluate(source, definition.get("to"));
        final Object input = evaluate(source, definition.get("input"));
        if (isNullish(toValue)) {
            return null;
        }
        final String target = targetTypeName(toValue);
        if (isNullish(input)) {
            return definition.containsKey("onNull") ? evaluate(source, definition.get("onNull")) : null;
        }
        try {
            return convert(input, target);
        } catch (final IllegalArgumentException conversionFailure) {
            if (definition.containsKey("onError")) {
                return evaluate(source, definition.get("onError"));
            }
            throw conversionFailure;
        }
    }

    private static String targetTypeName(final Object toValue) {
        if (toValue instanceof String name) {
            if (Set.of("double", "string", "objectId", "bool", "date", "int", "long", "decimal").contains(name)) {
                return name;
            }
            throw new IllegalArgumentException("Unknown type name: " + name);
        }
        if (toValue instanceof Number number && AggregationExpressions.isIntegral(number)) {
            return switch ((int) AggregationExpressions.integralLong(number)) {
                case 1 -> "double";
                case 2 -> "string";
                case 7 -> "objectId";
                case 8 -> "bool";
                case 9 -> "date";
                case 16 -> "int";
                case 18 -> "long";
                case 19 -> "decimal";
                default -> throw new IllegalArgumentException(
                        "In $convert, numeric value for 'to' does not correspond to a BSON type: " + number);
            };
        }
        throw new IllegalArgumentException(
                "$convert's 'to' argument must be a string or number, but is " + AggregationExpressions.typeName(toValue));
    }

    static Object convert(final Object value, final String target) {
        return switch (target) {
            case "int" -> toInt(value);
            case "long" -> toLong(value);
            case "double" -> toDouble(value);
            case "decimal" -> toDecimal(value);
            case "bool" -> toBool(value);
            case "string" -> AggregationExpressions.stringifyForToString(value);
            case "objectId" -> toObjectId(value);
            case "date" -> toDate(value);
            default -> throw new IllegalArgumentException("Unknown type name: " + target);
        };
    }

    private static Object toInt(final Object value) {
        if (value instanceof Boolean booleanValue) {
            return booleanValue ? 1 : 0;
        }
        if (value instanceof String text) {
            if (!INTEGER_TEXT.matcher(text).matches()) {
                throw conversionFailure("Failed to parse number '" + text + "' in $convert with no onError value");
            }
            try {
                return Integer.parseInt(text);
            } catch (final NumberFormatException overflow) {
                throw conversionFailure("Failed to parse number '" + text + "' in $convert with no onError value: Overflow");
            }
        }
        final long whole = truncatedWhole(value, "int");
        if (whole < Integer.MIN_VALUE || whole > Integer.MAX_VALUE) {
            throw conversionFailure("Conversion would overflow target type in $convert with no onError value: " + value);
        }
        return (int) whole;
    }

    private static Object toLong(final Object value) {
        if (value instanceof Boolean booleanValue) {
            return booleanValue ? 1L : 0L;
        }
        if (value instanceof String text) {
            if (!INTEGER_TEXT.matcher(text).matches()) {
                throw conversionFailure("Failed to parse number '" + text + "' in $convert with no onError value");
            }
            try {
                return Long.parseLong(text);
            } catch (final NumberFormatException overflow) {
                throw conversionFailure("Failed to parse number '" + text + "' in $convert with no onError value: Overflow");
            }
        }
        if (value instanceof Date || value instanceof Instant) {
            return AggregationExpressions.coerceInstant(value).toEpochMilli();
        }
        return truncatedWhole(value, "long");
    }

    private static long truncatedWhole(final Object value, final String target) {
        if (!(value instanceof Number number) || !isBsonNumber(number)) {
            throw unsupportedConversion(value, target);
        }
        if (number instanceof Double || number instanceof Float) {
            final double raw = number.doubleValue();
            if (!Double.isFinite(raw)) {
                throw conversionFailure("Attempt to convert NaN or infinity value to integer type in $convert with no onError value: " + raw);
            }
            if (raw >= 0x1p63 || raw < -0x1p63) {
                throw conversionFailure("Conversion would overflow target type in $convert with no onError value: " + raw);
            }
            return (long) raw;
        }
        if (isDecimal(number)) {
            try {
                return AggregationExpressions.toBigDecimal(number).setScale(0, RoundingMode.DOWN).longValueExact();
            } catch (final ArithmeticException overflow) {
                throw conversionFailure("Conversion would overflow target type in $convert with no onError value: " + number);
            }
        }
        return number.longValue();
    }

    private static Object toDouble(final Object value) {
        if (value instanceof Boolean booleanValue) {
            return booleanValue ? 1d : 0d;
        }
        if (value instanceof String text) {
            final String normalized = text.toLowerCase(Locale.ROOT);
            switch (normalized) {
                case "nan", "-nan" -> {
                    return Double.NaN;
                }
                case "inf", "infinity", "+inf", "+infinity" -> {
                    return Double.POSITIVE_INFINITY;
                }
                case "-inf", "-infinity" -> {
                    return Double.NEGATIVE_INFINITY;
                }
                default -> {
                    if (!DOUBLE_TEXT.matcher(text).matches()) {
                        throw conversionFailure("Failed to parse number '" + text + "' in $convert with no onError value");
                    }
                    final double parsed = Double.parseDouble(text);
                    if (Double.isInfinite(parsed)) {
                        throw conversionFailure("Failed to parse number '" + text + "' in $convert with no onError value: Out of range");
                    }
                    return parsed;
                }
            }
        }
        if (value instanceof Date || value instanceof Instant) {
            return (double) AggregationExpressions.coerceInstant(value).toEpochMilli();
        }
        if (!(value instanceof Number number) || !isBsonNumber(number)) {
            throw unsupportedConversion(value, "double");
        }
        if (isDecimal(number)) {
            final double converted = BsonNumbers.toDouble(number);
            if (Double.isInfinite(converted) && BsonNumbers.isFinite(number)) {
                throw conversionFailure("Conversion would overflow target type in $convert with no onError value: " + number);
            }
            return converted;
        }
        return number.doubleValue();
    }

    private static Object toDecimal(final Object value) {
        if (value instanceof Boolean booleanValue) {
            return new Decimal128(booleanValue ? 1 : 0);
        }
        if (value instanceof String text) {
            try {
                return Decimal128.parse(text);
            } catch (final NumberFormatException exception) {
                throw conversionFailure("Failed to parse number '" + text + "' in $convert with no onError value");
            }
        }
        if (value instanceof Date || value instanceof Instant) {
            return new Decimal128(AggregationExpressions.coerceInstant(value).toEpochMilli());
        }
        if (!(value instanceof Number number) || !isBsonNumber(number)) {
            throw unsupportedConversion(value, "decimal");
        }
        if (number instanceof Decimal128) {
            return number;
        }
        return BsonNumbers.toDecimal128(number);
    }

    private static Object toBool(final Object value) {
        if (value instanceof Boolean) {
            return value;
        }
        if (value instanceof Number number && isBsonNumber(number)) {
            if (number instanceof Decimal128 decimal && decimal.isNaN()) {
                return true;
            }
            if (number instanceof Double || number instanceof Float) {
                return number.doubleValue() != 0d;
            }
            return !BsonNumbers.isZero(number);
        }
        if (value instanceof String || value instanceof ObjectId || value instanceof Date
                || value instanceof Instant || value instanceof BsonTimestamp) {
            return true;
        }
        throw unsupportedConversion(value, "bool");
    }

    private static Object toObjectId(final Object value) {
        if (value instanceof ObjectId) {
            return value;
        }
        if (value instanceof String text) {
            if (!ObjectId.isValid(text) || text.length() != 24) {
                throw conversionFailure("Failed to parse objectId '" + text + "' in $convert with no onError value: Invalid string length for parsing to OID, expected 24 but found " + text.length());
            }
            return new ObjectId(text);
        }
        throw unsupportedConversion(value, "objectId");
    }

    private static Object toDate(final Object value) {
        if (value instanceof Date date) {
            return new Date(date.getTime());
        }
        if (value instanceof Instant || value instanceof BsonTimestamp || value instanceof ObjectId) {
            return Date.from(AggregationExpressions.coerceInstant(value));
        }
        if (value instanceof String text) {
            return AggregationDateExpressions.parseDateString(text, null, null);
        }
        if (value instanceof Long longValue) {
            return new Date(longValue);
        }
        if (value instanceof Number number && (isFloating(number) || isDecimal(number))) {
            return new Date(truncatedWhole(value, "date"));
        }
        throw unsupportedConversion(value, "date");
    }

    private static IllegalArgumentException unsupportedConversion(final Object value, final String target) {
        return conversionFailure("Unsupported conversion from " + AggregationExpressions.typeName(value)
                + " to " + target + " in $convert with no onError value");
    }

    private static IllegalArgumentException conversionFailure(final String message) {
        return new IllegalArgumentException(message);
    }

    // ---- strings ----

    private static Object evaluateRegex(final Document source, final Object operand, final String operator) {
        final Map<String, Object> definition = AggregationArrayExpressions.definition(
                operand, operator, Set.of("input", "regex", "options"), Set.of("input", "regex"));
        final Object input = evaluate(source, definition.get("input"));
        final Object regexValue = evaluate(source, definition.get("regex"));
        final Object optionsValue = definition.containsKey("options") ? evaluate(source, definition.get("options")) : null;
        if (!isNullish(input) && !(input instanceof String)) {
            throw new IllegalArgumentException(operator + " needs 'input' to be of type string");
        }
        final String pattern;
        String flags = "";
        if (regexValue instanceof BsonRegularExpression bsonRegex) {
            pattern = bsonRegex.getPattern();
            flags = bsonRegex.getOptions();
        } else if (regexValue instanceof Pattern javaPattern) {
            pattern = javaPattern.pattern();
            flags = javaFlags(javaPattern.flags());
        } else if (regexValue instanceof String text) {
            pattern = text;
        } else if (isNullish(regexValue)) {
            pattern = null;
        } else {
            throw new IllegalArgumentException(operator + " needs 'regex' to be of type string or regex");
        }
        if (!isNullish(optionsValue)) {
            if (!(optionsValue instanceof String options)) {
                throw new IllegalArgumentException(operator + " needs 'options' to be of type string");
            }
            if (!flags.isEmpty() && !options.isEmpty()) {
                throw new IllegalArgumentException(
                        operator + ": found regex option(s) specified in both 'regex' and 'option' fields");
            }
            flags = flags + options;
        }
        if (isNullish(input) || pattern == null) {
            return switch (operator) {
                case "$regexMatch" -> false;
                case "$regexFind" -> null;
                default -> new ArrayList<>();
            };
        }
        final Pattern compiled = compileRegex(pattern, flags, operator);
        final String text = (String) input;
        final Matcher matcher = compiled.matcher(text);
        if ("$regexMatch".equals(operator)) {
            return matcher.find();
        }
        if ("$regexFind".equals(operator)) {
            return matcher.find() ? matchDocument(text, matcher) : null;
        }
        final List<Object> matches = new ArrayList<>();
        int from = 0;
        while (from <= text.length() && matcher.find(from)) {
            matches.add(matchDocument(text, matcher));
            if (matcher.end() == matcher.start()) {
                if (matcher.end() >= text.length()) {
                    break;
                }
                from = matcher.end() + Character.charCount(text.codePointAt(matcher.end()));
            } else {
                from = matcher.end();
            }
        }
        return matches;
    }

    private static Document matchDocument(final String text, final Matcher matcher) {
        final List<Object> captures = new ArrayList<>(matcher.groupCount());
        for (int group = 1; group <= matcher.groupCount(); group++) {
            captures.add(matcher.group(group));
        }
        return new Document("match", matcher.group())
                .append("idx", text.codePointCount(0, matcher.start()))
                .append("captures", captures);
    }

    private static Pattern compileRegex(final String pattern, final String flags, final String operator) {
        int javaFlags = 0;
        for (final char flag : flags.toCharArray()) {
            javaFlags |= switch (flag) {
                case 'i' -> Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE;
                case 'm' -> Pattern.MULTILINE;
                case 's' -> Pattern.DOTALL;
                case 'x' -> Pattern.COMMENTS;
                case 'u' -> 0;
                default -> throw new IllegalArgumentException(operator + " invalid flag in regex options: " + flag);
            };
        }
        try {
            return Pattern.compile(pattern, javaFlags);
        } catch (final PatternSyntaxException exception) {
            throw new IllegalArgumentException(operator + ": Invalid regular expression: " + exception.getDescription());
        }
    }

    private static String javaFlags(final int flags) {
        final StringBuilder builder = new StringBuilder();
        if ((flags & Pattern.CASE_INSENSITIVE) != 0) {
            builder.append('i');
        }
        if ((flags & Pattern.MULTILINE) != 0) {
            builder.append('m');
        }
        if ((flags & Pattern.DOTALL) != 0) {
            builder.append('s');
        }
        if ((flags & Pattern.COMMENTS) != 0) {
            builder.append('x');
        }
        return builder.toString();
    }

    private static Object evaluateReplace(
            final Document source, final Object operand, final String operator, final boolean all) {
        final Map<String, Object> definition = AggregationArrayExpressions.definition(
                operand, operator, Set.of("input", "find", "replacement"), Set.of("input", "find", "replacement"));
        final Object input = evaluate(source, definition.get("input"));
        final Object find = evaluate(source, definition.get("find"));
        final Object replacement = evaluate(source, definition.get("replacement"));
        for (final Object[] argument : new Object[][] {{"input", input}, {"find", find}, {"replacement", replacement}}) {
            if (!isNullish(argument[1]) && !(argument[1] instanceof String)) {
                throw new IllegalArgumentException(operator + " requires that '" + argument[0]
                        + "' be a string, found: " + AggregationExpressions.typeName(argument[1]));
            }
        }
        if (isNullish(input) || isNullish(find) || isNullish(replacement)) {
            return null;
        }
        final String text = (String) input;
        final String target = (String) find;
        final String substitute = (String) replacement;
        if (all) {
            return text.replace(target, substitute);
        }
        final int found = text.indexOf(target);
        return found < 0 ? text : text.substring(0, found) + substitute + text.substring(found + target.length());
    }

    private static Object evaluateIndexOf(
            final Document source, final Object operand, final String operator, final boolean bytes) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, operator, 2, null);
        if (arguments.size() > 4) {
            throw new IllegalArgumentException(operator + " takes at most 4 arguments");
        }
        final Object input = evaluate(source, arguments.get(0));
        if (isNullish(input)) {
            return null;
        }
        if (!(input instanceof String text)) {
            throw new IllegalArgumentException(operator + " requires a string as the first argument, found: "
                    + AggregationExpressions.typeName(input));
        }
        final Object needleValue = evaluate(source, arguments.get(1));
        if (!(needleValue instanceof String needle)) {
            throw new IllegalArgumentException(operator + " requires a string as the second argument, found: "
                    + AggregationExpressions.typeName(needleValue));
        }
        final int start = arguments.size() > 2
                ? AggregationExpressions.readNonNegativeInt(evaluate(source, arguments.get(2)), operator + " starting index")
                : 0;
        final int length = bytes ? text.getBytes(StandardCharsets.UTF_8).length : text.codePointCount(0, text.length());
        final int end = arguments.size() > 3
                ? Math.min(length, AggregationExpressions.readNonNegativeInt(evaluate(source, arguments.get(3)), operator + " ending index"))
                : length;
        if (start > length || start > end) {
            return -1;
        }
        if (bytes) {
            final byte[] haystack = text.getBytes(StandardCharsets.UTF_8);
            final byte[] target = needle.getBytes(StandardCharsets.UTF_8);
            for (int index = start; index + target.length <= end; index++) {
                boolean matched = true;
                for (int offset = 0; offset < target.length && matched; offset++) {
                    matched = haystack[index + offset] == target[offset];
                }
                if (matched) {
                    return index;
                }
            }
            return -1;
        }
        final int needleLength = needle.codePointCount(0, needle.length());
        for (int index = start; index + needleLength <= end; index++) {
            final int offset = text.offsetByCodePoints(0, index);
            if (text.startsWith(needle, offset)) {
                return index;
            }
        }
        return -1;
    }

    private static Object evaluateStrcasecmp(final Document source, final Object operand) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, "$strcasecmp", 2, 2);
        final String left = caseInsensitiveText(evaluate(source, arguments.get(0)));
        final String right = caseInsensitiveText(evaluate(source, arguments.get(1)));
        return Integer.signum(left.compareTo(right));
    }

    // Only ASCII letters fold, as on the server.
    private static String caseInsensitiveText(final Object value) {
        if (isNullish(value)) {
            return "";
        }
        final String text = AggregationExpressions.stringifyForCase(value);
        final StringBuilder folded = new StringBuilder(text.length());
        for (int index = 0; index < text.length(); index++) {
            final char current = text.charAt(index);
            folded.append(current >= 'a' && current <= 'z' ? (char) (current - 32) : current);
        }
        return folded.toString();
    }

    // Byte offsets are UTF-8 offsets; an offset that splits a multi-byte character is rejected.
    private static Object evaluateSubstrBytes(final Document source, final Object operand, final String operator) {
        final List<?> arguments = AggregationExpressions.requireArguments(operand, operator, 3, 3);
        final Object input = evaluate(source, arguments.get(0));
        final String text = isNullish(input) ? "" : AggregationExpressions.stringifyForCase(input);
        final Object startValue = evaluate(source, arguments.get(1));
        final Object lengthValue = evaluate(source, arguments.get(2));
        if (!(startValue instanceof Number startNumber) || !AggregationExpressions.isIntegral(startNumber)) {
            throw new IllegalArgumentException(operator + ": starting index must be a numeric type");
        }
        if (!(lengthValue instanceof Number lengthNumber) || !AggregationExpressions.isIntegral(lengthNumber)) {
            throw new IllegalArgumentException(operator + ": length must be a numeric type");
        }
        final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        final long start = AggregationExpressions.integralLong(startNumber);
        final long length = AggregationExpressions.integralLong(lengthNumber);
        if (start < 0) {
            if ("$substr".equals(operator)) {
                return "";
            }
            throw new IllegalArgumentException(operator + ": starting index must be non-negative (got: " + start + ")");
        }
        if (start >= bytes.length) {
            return "";
        }
        final int from = (int) start;
        final int to = length < 0 ? bytes.length : (int) Math.min(bytes.length, start + length);
        if (isContinuationByte(bytes, from)) {
            throw new IllegalArgumentException(operator + ":  Invalid range, starting index is a UTF-8 continuation byte.");
        }
        if (to < bytes.length && isContinuationByte(bytes, to)) {
            throw new IllegalArgumentException(operator + ":  Invalid range, ending index is in the middle of a UTF-8 character.");
        }
        return new String(bytes, from, to - from, StandardCharsets.UTF_8);
    }

    private static boolean isContinuationByte(final byte[] bytes, final int index) {
        return (bytes[index] & 0xC0) == 0x80;
    }

    private static Object evaluateStrLenBytes(final Document source, final Object operand) {
        final Object value = evaluate(source, AggregationExpressions.soleExpression(operand, "$strLenBytes"));
        if (!(value instanceof String text)) {
            throw new IllegalArgumentException("$strLenBytes requires a string argument, found: "
                    + AggregationExpressions.typeName(value));
        }
        return text.getBytes(StandardCharsets.UTF_8).length;
    }

    // ---- helpers ----

    private static Object evaluate(final Document source, final Object expression) {
        return AggregationExpressions.evaluate(source, expression);
    }

    private static boolean isNullish(final Object value) {
        return value == null || AggregationExpressions.isMissing(value);
    }

    private static Number requireNumber(final Object value, final String operator) {
        if (!(value instanceof Number number) || !isBsonNumber(number)) {
            throw new IllegalArgumentException(operator + " only supports numeric types, not "
                    + AggregationExpressions.typeName(value));
        }
        return number;
    }

    private static boolean isBsonNumber(final Number number) {
        return number instanceof Integer || number instanceof Long || number instanceof Double
                || number instanceof Decimal128 || number instanceof Float || number instanceof Short
                || number instanceof Byte || number instanceof BigDecimal || number instanceof BigInteger;
    }

    private static boolean isDecimal(final Number number) {
        return number instanceof Decimal128 || number instanceof BigDecimal;
    }

    private static boolean isFloating(final Number number) {
        return number instanceof Double || number instanceof Float;
    }

    private static boolean isWholeType(final Number number) {
        return number instanceof Integer || number instanceof Long || number instanceof Short
                || number instanceof Byte || number instanceof BigInteger;
    }

    private static boolean isNegativeDecimal(final Number number) {
        return isDecimal(number) && BsonNumbers.isFinite(number)
                && AggregationExpressions.toBigDecimal(number).signum() < 0;
    }

    private static BigDecimal exactDecimal(final Number number) {
        return BsonNumbers.toBigDecimal(isFloating(number) ? BsonNumbers.toDecimal128(number) : number);
    }

    private static Object rebox(final Number original, final BigDecimal value) {
        if (!(original instanceof Decimal128 decimal)) {
            return value;
        }
        final Decimal128 result = BsonNumbers.decimal(value);
        return value.signum() == 0 && decimal.isNegative() ? BsonNumbers.negate(result) : result;
    }

    private static Object decimalOrDouble(final Number input, final double result) {
        if (!isDecimal(input)) {
            return result;
        }
        return Double.isFinite(result)
                ? new Decimal128(new BigDecimal(result, MathContext.DECIMAL64))
                : BsonNumbers.toDecimal128(result);
    }
}
