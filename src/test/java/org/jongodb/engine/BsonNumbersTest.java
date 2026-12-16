package org.jongodb.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Date;
import java.util.List;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;

/** Expected values were read from a MongoDB 7.0 server. */
class BsonNumbersTest {
    private static final Document DOC = Document.parse("""
            {
              i: 7,
              l: {$numberLong: "9000000000"},
              d: 2.5,
              dec: {$numberDecimal: "1.25"},
              nan: {$numberDecimal: "NaN"},
              t: {$date: "2026-03-08T09:30:15.123Z"},
              t2: {$date: "2026-11-01T18:05:00Z"}
            }
            """);

    private static Object eval(final String expressionJson) {
        return AggregationExpressions.evaluate(DOC, Document.parse("{e: " + expressionJson + "}").get("e"));
    }

    private static Decimal128 decimal(final String text) {
        return Decimal128.parse(text);
    }

    @Test
    void arithmeticReturnsTheWidestOperandType() {
        assertEquals(8, eval("{$add: ['$i', 1]}"));
        assertEquals(2147483648L, eval("{$add: [2147483647, 1]}"));
        assertEquals(9000000007L, eval("{$add: ['$i', '$l']}"));
        assertEquals(9.5, eval("{$add: ['$i', '$d']}"));
        assertEquals(decimal("8.25"), eval("{$add: ['$i', '$dec']}"));
        assertEquals(9.223372036854776E18, eval("{$add: [{$numberLong: '9223372036854775807'}, 1]}"));
        assertEquals(49, eval("{$multiply: ['$i', '$i']}"));
        assertEquals(10, eval("{$subtract: ['$i', -3]}"));
        assertEquals(3.5, eval("{$divide: ['$i', 2]}"));
        assertEquals(decimal("0.625"), eval("{$divide: ['$dec', 2]}"));
        assertEquals(0, eval("{$add: []}"));
        assertEquals(1, eval("{$multiply: []}"));
        assertEquals(7, eval("{$add: '$i'}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$divide: ['$dec', 0]}"));
    }

    @Test
    void doublesUseBinaryArithmetic() {
        assertEquals(0.30000000000000004, eval("{$add: [0.1, 0.2]}"));
        assertEquals(0.19999999999999998, eval("{$subtract: [0.3, 0.1]}"));
        assertEquals(0.30000000000000004, eval("{$multiply: [0.1, 3]}"));
        assertEquals(2.9999999999999996, eval("{$divide: [0.3, 0.1]}"));
        assertEquals(2.67, eval("{$round: [2.675, 2]}"));
        assertEquals(4.34, eval("{$trunc: [4.35, 2]}"));
    }

    @Test
    void doublesEnterDecimalArithmeticWithFifteenDigits() {
        assertEquals(decimal("2.50000000000000"), eval("{$toDecimal: '$d'}"));
        assertEquals(decimal("123456789.123457"), eval("{$toDecimal: 123456789.123456789}"));
        assertEquals(decimal("0"), eval("{$toDecimal: 0.0}"));
        assertEquals(decimal("3.75000000000000"), eval("{$add: ['$dec', '$d']}"));
    }

    @Test
    void datesAddAndSubtract() {
        final Instant start = Instant.parse("2026-03-08T09:30:15.123Z");
        assertEquals(Date.from(start.plusMillis(1000)), eval("{$add: ['$t', 1000]}"));
        assertEquals(Date.from(start.plusMillis(9000000003L)), eval("{$add: [1, '$t', 2, '$l']}"));
        assertEquals(Date.from(start.minusMillis(1)), eval("{$add: ['$t', -0.5]}"));
        assertEquals(Date.from(start.plusMillis(2)), eval("{$add: ['$t', {$numberDecimal: '2.5'}]}"));
        assertEquals(Date.from(start.minusMillis(1000)), eval("{$subtract: ['$t', 1000]}"));
        assertEquals(20594084877L, eval("{$subtract: ['$t2', '$t']}"));
        assertNull(eval("{$add: ['$t', null]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$add: ['$t', '$t2']}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$subtract: [1000, '$t']}"));
    }

    @Test
    void dateDiffIgnoresOffsetChanges() {
        final String range = "startDate: '$t', endDate: '$t2', timezone: 'America/New_York'";
        assertEquals(5721L, eval("{$dateDiff: {" + range + ", unit: 'hour'}}"));
        assertEquals(343235L, eval("{$dateDiff: {" + range + ", unit: 'minute'}}"));
    }

    @Test
    void sumCompensatesRoundingAndAverageKeepsDecimals() {
        assertEquals(0.6, eval("{$sum: [0.1, 0.2, 0.3]}"));
        assertEquals(0.6000000000000001, eval("{$add: [0.1, 0.2, 0.3]}"));
        assertEquals(9223372036854775803L, eval("{$sum: [{$numberLong: '9223372036854775807'}, 1, -5]}"));
        assertEquals(decimal("1.350000000000000005551115123125783"), eval("{$sum: ['$dec', 0.1]}"));

        final List<Document> rows = List.of(
                new Document("v", decimal("1.25")), new Document("v", decimal("2.25")), new Document("v", "ignored"));
        final Document totals = AggregationPipeline.execute(
                        rows,
                        List.of(Document.parse("{$group: {_id: null, sum: {$sum: '$v'}, avg: {$avg: '$v'}}}")))
                .get(0);
        assertEquals(decimal("3.50"), totals.get("sum"));
        assertEquals(decimal("1.75"), totals.get("avg"));
    }

    @Test
    void nonFiniteAndNegativeZeroDecimalsAreOrdinaryValues() {
        assertEquals(Decimal128.NaN, eval("{$add: ['$nan', 1]}"));
        assertEquals(Decimal128.POSITIVE_INFINITY, eval("{$multiply: [{$numberDecimal: 'Infinity'}, 2]}"));
        assertEquals(decimal("0E-6176"), eval("{$divide: [{$numberDecimal: '2'}, {$numberDecimal: 'Infinity'}]}"));
        assertEquals(decimal("-0"), eval("{$multiply: [{$numberDecimal: '-0'}, 2]}"));
        assertEquals(decimal("0"), eval("{$abs: {$numberDecimal: '-0'}}"));
        assertEquals("-0", eval("{$toString: {$numberDecimal: '-0'}}"));
        assertEquals(true, eval("{$toBool: '$nan'}"));
        assertEquals(true, eval("{$lt: ['$nan', 5]}"));
        assertEquals(false, eval("{$eq: [0.1, {$numberDecimal: '0.1'}]}"));
        assertEquals(true, eval("{$eq: [0.5, {$numberDecimal: '0.5'}]}"));
    }

    @Test
    void numbersThatCompareEqualHashEqually() {
        final List<List<Number>> groups = List.of(
                List.of(5, 5L, 5.0, decimal("5"), decimal("5.0")),
                List.of(0, 0L, 0.0, -0.0, decimal("-0"), decimal("0E+3")),
                List.of(1000, 1e3, decimal("1E+3")),
                List.of(0.5, decimal("0.50")),
                List.of(Double.NaN, Decimal128.NaN),
                List.of(Double.POSITIVE_INFINITY, Decimal128.POSITIVE_INFINITY));
        for (final List<Number> group : groups) {
            for (final Number value : group) {
                assertEquals(0, BsonNumbers.compare(group.get(0), value), () -> group + " / " + value);
                assertEquals(BsonNumbers.hash(group.get(0)), BsonNumbers.hash(value), () -> group + " / " + value);
            }
        }
        assertTrue(BsonNumbers.compare(Decimal128.NaN, Double.NEGATIVE_INFINITY) < 0);
        assertTrue(BsonNumbers.compare(9007199254740993L, 9007199254740992.0) > 0);
    }
}
