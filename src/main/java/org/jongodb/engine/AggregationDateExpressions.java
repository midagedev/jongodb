package org.jongodb.engine;

import java.time.DateTimeException;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.IsoFields;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.bson.Document;

/** Date arithmetic, construction, and parsing aggregation expressions. */
final class AggregationDateExpressions {
    private static final Set<String> UNITS =
            Set.of("year", "quarter", "month", "week", "day", "hour", "minute", "second", "millisecond");
    // Default $dateFromString form: date, optional time (T or space separated), optional zone suffix.
    private static final Pattern ISO_DATE = Pattern.compile(
            "(\\d{4})-(\\d{1,2})-(\\d{1,2})"
                    + "(?:[T ](\\d{1,2}):(\\d{2})(?::(\\d{2})(?:\\.(\\d{1,9}))?)?)?"
                    + "\\s*(Z|[+-]\\d{2}(?::?\\d{2})?)?");

    private AggregationDateExpressions() {}

    static Object evaluateOperator(final Document source, final String operator, final Object operand) {
        return switch (operator) {
            case "$dateAdd" -> evaluateDateAdd(source, operand, "$dateAdd", 1);
            case "$dateSubtract" -> evaluateDateAdd(source, operand, "$dateSubtract", -1);
            case "$dateDiff" -> evaluateDateDiff(source, operand);
            case "$dateFromString" -> evaluateDateFromString(source, operand);
            case "$dateFromParts" -> evaluateDateFromParts(source, operand);
            case "$dateToParts" -> evaluateDateToParts(source, operand);
            default -> AggregationExpressions.UNHANDLED;
        };
    }

    private static Object evaluateDateAdd(
            final Document source, final Object operand, final String operator, final int sign) {
        final Map<String, Object> definition = AggregationArrayExpressions.definition(
                operand, operator, Set.of("startDate", "unit", "amount", "timezone"),
                Set.of("startDate", "unit", "amount"));
        final Object start = evaluate(source, definition.get("startDate"));
        final Object unitValue = evaluate(source, definition.get("unit"));
        final Object amountValue = evaluate(source, definition.get("amount"));
        final Object timezoneValue = definition.containsKey("timezone") ? evaluate(source, definition.get("timezone")) : "UTC";
        if (isNullish(start) || isNullish(unitValue) || isNullish(amountValue) || isNullish(timezoneValue)) {
            return null;
        }
        final Instant instant = requireDate(start, operator + " requires startDate to be convertible to a date");
        final String unit = requireUnit(unitValue, operator);
        if (!(amountValue instanceof Number amountNumber) || !AggregationExpressions.isIntegral(amountNumber)) {
            throw new IllegalArgumentException(operator + " expects integer amount of time units");
        }
        final long amount = Math.multiplyExact(AggregationExpressions.integralLong(amountNumber), (long) sign);
        return Date.from(addUnits(instant, unit, amount, zone(timezoneValue, operator)));
    }

    /** Moves an instant by calendar units; a day missing from the target month falls back to its last day. */
    static Instant addUnits(final Instant instant, final String unit, final long amount, final ZoneId zone) {
        return switch (unit) {
            case "millisecond" -> instant.plusMillis(amount);
            case "second" -> instant.plusSeconds(amount);
            case "minute" -> instant.plus(amount, ChronoUnit.MINUTES);
            case "hour" -> instant.plus(amount, ChronoUnit.HOURS);
            default -> {
                final ZonedDateTime zoned = instant.atZone(zone);
                final ZonedDateTime moved = switch (unit) {
                    case "day" -> zoned.plusDays(amount);
                    case "week" -> zoned.plusWeeks(amount);
                    case "month" -> zoned.plusMonths(amount);
                    case "quarter" -> zoned.plusMonths(Math.multiplyExact(amount, 3L));
                    default -> zoned.plusYears(amount);
                };
                yield moved.toInstant();
            }
        };
    }

    // Counts unit boundaries crossed between the two dates in the zone, as the server does: from
    // 2020-12-31 to 2021-01-01 is one year.
    private static Object evaluateDateDiff(final Document source, final Object operand) {
        final Map<String, Object> definition = AggregationArrayExpressions.definition(
                operand, "$dateDiff", Set.of("startDate", "endDate", "unit", "timezone", "startOfWeek"),
                Set.of("startDate", "endDate", "unit"));
        final Object start = evaluate(source, definition.get("startDate"));
        final Object end = evaluate(source, definition.get("endDate"));
        final Object unitValue = evaluate(source, definition.get("unit"));
        final Object timezoneValue = definition.containsKey("timezone") ? evaluate(source, definition.get("timezone")) : "UTC";
        if (isNullish(start) || isNullish(end) || isNullish(unitValue) || isNullish(timezoneValue)) {
            return null;
        }
        final Instant startInstant = requireDate(start, "$dateDiff requires 'startDate' to be a date");
        final Instant endInstant = requireDate(end, "$dateDiff requires 'endDate' to be a date");
        final String unit = requireUnit(unitValue, "$dateDiff");
        final ZoneId zone = zone(timezoneValue, "$dateDiff");
        DayOfWeek startOfWeek = DayOfWeek.SUNDAY;
        if ("week".equals(unit) && definition.containsKey("startOfWeek")) {
            final Object startOfWeekValue = evaluate(source, definition.get("startOfWeek"));
            if (isNullish(startOfWeekValue)) {
                return null;
            }
            startOfWeek = AggregationExpressions.parseDayOfWeek(startOfWeekValue);
        }
        final LocalDateTime from = startInstant.atZone(zone).toLocalDateTime();
        final LocalDateTime to = endInstant.atZone(zone).toLocalDateTime();
        final long difference = switch (unit) {
            case "millisecond" -> endInstant.toEpochMilli() - startInstant.toEpochMilli();
            case "second" -> clockBoundaries(startInstant, endInstant, zone, 1_000L);
            case "minute" -> clockBoundaries(startInstant, endInstant, zone, 60_000L);
            case "hour" -> clockBoundaries(startInstant, endInstant, zone, 3_600_000L);
            case "day" -> ChronoUnit.DAYS.between(from.toLocalDate(), to.toLocalDate());
            case "week" -> weekBoundaries(from.toLocalDate(), to.toLocalDate(), startOfWeek);
            case "month" -> monthIndex(to.toLocalDate()) - monthIndex(from.toLocalDate());
            case "quarter" -> Math.floorDiv(monthIndex(to.toLocalDate()), 3L)
                    - Math.floorDiv(monthIndex(from.toLocalDate()), 3L);
            default -> (long) to.getYear() - from.getYear();
        };
        return difference;
    }

    // Boundaries fall on the local clock, but a change of UTC offset between the dates is not elapsed time.
    private static long clockBoundaries(
            final Instant start, final Instant end, final ZoneId zone, final long unitMillis) {
        final long startOffset = zone.getRules().getOffset(start).getTotalSeconds() * 1_000L;
        final long endOffset = zone.getRules().getOffset(end).getTotalSeconds() * 1_000L;
        return Math.floorDiv(end.toEpochMilli() + endOffset, unitMillis)
                - Math.floorDiv(start.toEpochMilli() + startOffset, unitMillis)
                - (endOffset - startOffset) / unitMillis;
    }

    private static long monthIndex(final LocalDate date) {
        return date.getYear() * 12L + date.getMonthValue() - 1;
    }

    private static long weekBoundaries(final LocalDate from, final LocalDate to, final DayOfWeek startOfWeek) {
        final LocalDate fromWeek = from.minusDays(Math.floorMod(from.getDayOfWeek().getValue() - startOfWeek.getValue(), 7));
        final LocalDate toWeek = to.minusDays(Math.floorMod(to.getDayOfWeek().getValue() - startOfWeek.getValue(), 7));
        return ChronoUnit.WEEKS.between(fromWeek, toWeek);
    }

    private static Object evaluateDateFromString(final Document source, final Object operand) {
        final Map<String, Object> definition = AggregationArrayExpressions.definition(
                operand, "$dateFromString", Set.of("dateString", "format", "timezone", "onError", "onNull"),
                Set.of("dateString"));
        final Object input = evaluate(source, definition.get("dateString"));
        final Object formatValue = definition.containsKey("format") ? evaluate(source, definition.get("format")) : null;
        final Object timezoneValue = definition.containsKey("timezone") ? evaluate(source, definition.get("timezone")) : null;
        if (definition.containsKey("format") && formatValue == null) {
            return null;
        }
        if (definition.containsKey("timezone") && isNullish(timezoneValue)) {
            return null;
        }
        if (formatValue != null && !(formatValue instanceof String)) {
            throw new IllegalArgumentException("$dateFromString requires that 'format' be a string, found: "
                    + AggregationExpressions.typeName(formatValue));
        }
        final ZoneId zone = timezoneValue == null ? null : zone(timezoneValue, "$dateFromString");
        if (isNullish(input)) {
            return definition.containsKey("onNull") ? evaluate(source, definition.get("onNull")) : null;
        }
        try {
            if (!(input instanceof String text)) {
                throw new IllegalArgumentException("$dateFromString requires that 'dateString' be a string, found: "
                        + AggregationExpressions.typeName(input) + " with value " + input);
            }
            return parseDateString(text, (String) formatValue, zone);
        } catch (final IllegalArgumentException failure) {
            if (definition.containsKey("onError")) {
                return evaluate(source, definition.get("onError"));
            }
            throw failure;
        }
    }

    /** Parses the default ISO-like form, or the given {@code $dateToString}-style format. */
    static Date parseDateString(final String text, final String format, final ZoneId zone) {
        final ParsedDate parsed = format == null ? parseIso(text) : parseFormatted(text, format);
        if (parsed.offset != null && zone != null) {
            throw new IllegalArgumentException("Error parsing date string '" + text
                    + "'; you cannot pass in a date/time string with time zone information together with a timezone argument");
        }
        try {
            final LocalDateTime local = LocalDateTime.of(parsed.year, parsed.month, parsed.day, parsed.hour, parsed.minute,
                    parsed.second, parsed.nanos);
            final ZoneId effective = parsed.offset != null ? parsed.offset : zone != null ? zone : ZoneOffset.UTC;
            return Date.from(local.atZone(effective).toInstant());
        } catch (final DateTimeException exception) {
            throw new IllegalArgumentException("Error parsing date string '" + text + "'; " + exception.getMessage());
        }
    }

    private static ParsedDate parseIso(final String text) {
        final Matcher matcher = ISO_DATE.matcher(text.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Error parsing date string '" + text + "'");
        }
        final ParsedDate parsed = new ParsedDate();
        parsed.year = Integer.parseInt(matcher.group(1));
        parsed.month = Integer.parseInt(matcher.group(2));
        parsed.day = Integer.parseInt(matcher.group(3));
        if (matcher.group(4) != null) {
            parsed.hour = Integer.parseInt(matcher.group(4));
            parsed.minute = Integer.parseInt(matcher.group(5));
        }
        if (matcher.group(6) != null) {
            parsed.second = Integer.parseInt(matcher.group(6));
        }
        if (matcher.group(7) != null) {
            final String fraction = (matcher.group(7) + "000000000").substring(0, 9);
            // Dates hold milliseconds; finer digits are truncated.
            parsed.nanos = Integer.parseInt(fraction) / 1_000_000 * 1_000_000;
        }
        if (matcher.group(8) != null) {
            parsed.offset = parseOffset(matcher.group(8), text);
        }
        return parsed;
    }

    private static ZoneOffset parseOffset(final String value, final String text) {
        if ("Z".equals(value)) {
            return ZoneOffset.UTC;
        }
        final String digits = value.substring(1).replace(":", "");
        final int hours = Integer.parseInt(digits.substring(0, 2));
        final int minutes = digits.length() > 2 ? Integer.parseInt(digits.substring(2)) : 0;
        final int sign = value.charAt(0) == '-' ? -1 : 1;
        try {
            return ZoneOffset.ofHoursMinutes(sign * hours, sign * minutes);
        } catch (final DateTimeException exception) {
            throw new IllegalArgumentException("Error parsing date string '" + text + "'; invalid offset " + value);
        }
    }

    private static ParsedDate parseFormatted(final String text, final String format) {
        final ParsedDate parsed = new ParsedDate();
        int position = 0;
        for (int index = 0; index < format.length(); index++) {
            final char current = format.charAt(index);
            if (current != '%') {
                if (position >= text.length() || text.charAt(position) != current) {
                    throw new IllegalArgumentException("Error parsing date string '" + text
                            + "'; the string does not match the format '" + format + "'");
                }
                position++;
                continue;
            }
            if (++index >= format.length()) {
                throw new IllegalArgumentException("Unmatched '%' at end of format string");
            }
            final char specifier = format.charAt(index);
            switch (specifier) {
                case '%' -> {
                    if (position >= text.length() || text.charAt(position) != '%') {
                        throw new IllegalArgumentException("Error parsing date string '" + text + "'");
                    }
                    position++;
                }
                case 'Y', 'm', 'd', 'H', 'M', 'S', 'L', 'j' -> {
                    final int width = switch (specifier) {
                        case 'Y' -> 4;
                        case 'L', 'j' -> 3;
                        default -> 2;
                    };
                    int end = position;
                    while (end < text.length() && end - position < width && Character.isDigit(text.charAt(end))) {
                        end++;
                    }
                    if (end == position) {
                        throw new IllegalArgumentException("Error parsing date string '" + text
                                + "'; expected digits for %" + specifier);
                    }
                    final int value = Integer.parseInt(text.substring(position, end));
                    switch (specifier) {
                        case 'Y' -> parsed.year = value;
                        case 'm' -> parsed.month = value;
                        case 'd' -> parsed.day = value;
                        case 'H' -> parsed.hour = value;
                        case 'M' -> parsed.minute = value;
                        case 'S' -> parsed.second = value;
                        case 'L' -> parsed.nanos = Integer.parseInt(
                                (text.substring(position, end) + "000").substring(0, 3)) * 1_000_000;
                        default -> parsed.dayOfYear = value;
                    }
                    position = end;
                }
                case 'z' -> {
                    final Matcher matcher = Pattern.compile("Z|[+-]\\d{2}:?\\d{2}").matcher(text);
                    if (!matcher.find(position) || matcher.start() != position) {
                        throw new IllegalArgumentException("Error parsing date string '" + text + "'; expected an offset");
                    }
                    parsed.offset = parseOffset(matcher.group(), text);
                    position = matcher.end();
                }
                case 'Z' -> {
                    final Matcher matcher = Pattern.compile("[+-]?\\d+").matcher(text);
                    if (!matcher.find(position) || matcher.start() != position) {
                        throw new IllegalArgumentException("Error parsing date string '" + text + "'; expected minutes offset");
                    }
                    parsed.offset = ZoneOffset.ofTotalSeconds(Integer.parseInt(matcher.group()) * 60);
                    position = matcher.end();
                }
                default -> throw new IllegalArgumentException(
                        "Invalid format character '%" + specifier + "' in format string");
            }
        }
        if (position != text.length()) {
            throw new IllegalArgumentException("Error parsing date string '" + text + "'; trailing data");
        }
        if (parsed.dayOfYear > 0) {
            final LocalDate date = LocalDate.ofYearDay(parsed.year, parsed.dayOfYear);
            parsed.month = date.getMonthValue();
            parsed.day = date.getDayOfMonth();
        }
        return parsed;
    }

    private static final class ParsedDate {
        private int year = 1970;
        private int month = 1;
        private int day = 1;
        private int hour;
        private int minute;
        private int second;
        private int nanos;
        private int dayOfYear;
        private ZoneOffset offset;
    }

    private static Object evaluateDateFromParts(final Document source, final Object operand) {
        final Map<String, Object> definition = AggregationArrayExpressions.definition(
                operand, "$dateFromParts",
                Set.of("year", "month", "day", "hour", "minute", "second", "millisecond",
                        "isoWeekYear", "isoWeek", "isoDayOfWeek", "timezone"),
                Set.of());
        final boolean iso = definition.containsKey("isoWeekYear");
        if (iso == definition.containsKey("year")) {
            throw new IllegalArgumentException(
                    "$dateFromParts requires either 'year' or 'isoWeekYear' (but not both) to be present");
        }
        if (iso && (definition.containsKey("month") || definition.containsKey("day"))) {
            throw new IllegalArgumentException("$dateFromParts cannot mix ISO week parts with 'month' or 'day'");
        }
        if (!iso && (definition.containsKey("isoWeek") || definition.containsKey("isoDayOfWeek"))) {
            throw new IllegalArgumentException("$dateFromParts cannot mix 'year' with ISO week parts");
        }
        final Map<String, Long> parts = new LinkedHashMap<>();
        for (final String name : iso
                ? new String[] {"isoWeekYear", "isoWeek", "isoDayOfWeek", "hour", "minute", "second", "millisecond"}
                : new String[] {"year", "month", "day", "hour", "minute", "second", "millisecond"}) {
            final long fallback = Set.of("month", "day", "isoWeek", "isoDayOfWeek").contains(name) ? 1L : 0L;
            if (!definition.containsKey(name)) {
                parts.put(name, fallback);
                continue;
            }
            final Object value = evaluate(source, definition.get(name));
            if (isNullish(value)) {
                return null;
            }
            if (!(value instanceof Number number) || !AggregationExpressions.isIntegral(number)) {
                throw new IllegalArgumentException("'" + name + "' must evaluate to an integer, found "
                        + AggregationExpressions.typeName(value) + " with value " + value);
            }
            parts.put(name, AggregationExpressions.integralLong(number));
        }
        final Object timezoneValue = definition.containsKey("timezone") ? evaluate(source, definition.get("timezone")) : "UTC";
        if (isNullish(timezoneValue)) {
            return null;
        }
        final ZoneId zone = zone(timezoneValue, "$dateFromParts");
        final long year = parts.get(iso ? "isoWeekYear" : "year");
        if (year < 1 || year > 9999) {
            throw new IllegalArgumentException("'" + (iso ? "isoWeekYear" : "year")
                    + "' must evaluate to an integer in the range 1 to 9999, found " + year);
        }
        final LocalDate base;
        if (iso) {
            base = LocalDate.of((int) year, 1, 4)
                    .with(IsoFields.WEEK_OF_WEEK_BASED_YEAR, 1)
                    .with(ChronoField.DAY_OF_WEEK, 1)
                    .plusWeeks(parts.get("isoWeek") - 1)
                    .plusDays(parts.get("isoDayOfWeek") - 1);
        } else {
            base = LocalDate.of((int) year, 1, 1)
                    .plusMonths(parts.get("month") - 1)
                    .plusDays(parts.get("day") - 1);
        }
        // Out-of-range parts carry into the next larger unit, as on the server.
        final LocalDateTime local = base.atStartOfDay()
                .plusHours(parts.get("hour"))
                .plusMinutes(parts.get("minute"))
                .plusSeconds(parts.get("second"))
                .plus(parts.get("millisecond"), ChronoUnit.MILLIS);
        return Date.from(local.atZone(zone).toInstant());
    }

    private static Object evaluateDateToParts(final Document source, final Object operand) {
        final Map<String, Object> definition = AggregationArrayExpressions.definition(
                operand, "$dateToParts", Set.of("date", "timezone", "iso8601"), Set.of("date"));
        final Object date = evaluate(source, definition.get("date"));
        final Object timezoneValue = definition.containsKey("timezone") ? evaluate(source, definition.get("timezone")) : "UTC";
        final Object isoValue = definition.containsKey("iso8601") ? evaluate(source, definition.get("iso8601")) : false;
        if (isNullish(date) || isNullish(timezoneValue) || isNullish(isoValue)) {
            return null;
        }
        if (!(isoValue instanceof Boolean iso)) {
            throw new IllegalArgumentException("iso8601 must evaluate to a bool, found "
                    + AggregationExpressions.typeName(isoValue));
        }
        final ZonedDateTime zoned = AggregationExpressions.coerceInstant(date).atZone(zone(timezoneValue, "$dateToParts"));
        final Document parts = new Document();
        if (iso) {
            parts.append("isoWeekYear", zoned.get(IsoFields.WEEK_BASED_YEAR))
                    .append("isoWeek", zoned.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR))
                    .append("isoDayOfWeek", zoned.get(ChronoField.DAY_OF_WEEK));
        } else {
            parts.append("year", zoned.getYear())
                    .append("month", zoned.getMonthValue())
                    .append("day", zoned.getDayOfMonth());
        }
        return parts.append("hour", zoned.getHour())
                .append("minute", zoned.getMinute())
                .append("second", zoned.getSecond())
                .append("millisecond", zoned.get(ChronoField.MILLI_OF_SECOND));
    }

    // ---- helpers ----

    private static Object evaluate(final Document source, final Object expression) {
        return AggregationExpressions.evaluate(source, expression);
    }

    private static boolean isNullish(final Object value) {
        return value == null || AggregationExpressions.isMissing(value);
    }

    private static Instant requireDate(final Object value, final String message) {
        try {
            return AggregationExpressions.coerceInstant(value);
        } catch (final IllegalArgumentException exception) {
            throw new IllegalArgumentException(message + ", found " + AggregationExpressions.typeName(value));
        }
    }

    static String requireUnit(final Object value, final String operator) {
        if (!(value instanceof String unit)) {
            throw new IllegalArgumentException(operator + " requires 'unit' to be a string, but got "
                    + AggregationExpressions.typeName(value));
        }
        final String normalized = unit.toLowerCase(Locale.ROOT);
        if (!UNITS.contains(normalized)) {
            throw new IllegalArgumentException("unknown time unit value: " + unit);
        }
        return normalized;
    }

    private static ZoneId zone(final Object value, final String operator) {
        if (!(value instanceof String timezone)) {
            throw new IllegalArgumentException(operator + " requires 'timezone' to be a string, but got "
                    + AggregationExpressions.typeName(value));
        }
        return AggregationExpressions.resolveZone(timezone);
    }
}
