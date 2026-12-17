package org.jongodb.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Date;
import java.util.List;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

class AggregationExpressionOperatorsTest {
    private static final Document DOC = Document.parse("""
            {
              _id: 1,
              n: 5,
              nums: [1, 2, 3, 4],
              tags: ["a", "b", "c"],
              items: [{sku: "x", price: 10, qty: 2}, {sku: "y", price: 4, qty: 1}, {sku: "z", qty: 7}],
              name: "  Hello World  ",
              nil: null,
              obj: {a: 1, b: "two"},
              when: {$date: "2024-01-31T10:30:00Z"}
            }
            """);

    private static Object eval(final String expressionJson) {
        return eval(DOC, expressionJson);
    }

    private static Object eval(final Document source, final String expressionJson) {
        return AggregationExpressions.evaluate(source, Document.parse("{e: " + expressionJson + "}").get("e"));
    }

    private static boolean missing(final String expressionJson) {
        return AggregationExpressions.isMissing(eval(expressionJson));
    }

    private static Date date(final String iso) {
        return Date.from(Instant.parse(iso));
    }

    // ---- variables ----

    @Test
    void letBindsVariablesAndEvaluatesThemInTheOuterScope() {
        assertEquals(15, eval("{$let: {vars: {a: '$n', b: 10}, in: {$add: ['$$a', '$$b']}}}"));
        assertEquals(1, eval("{$let: {vars: {o: '$obj'}, in: '$$o.a'}}"));
        assertEquals(6, eval("{$let: {vars: {x: 1}, in: {$let: {vars: {x: {$add: ['$$x', 5]}}, in: '$$x'}}}}"));
        assertNull(eval("{$let: {vars: {v: '$nil'}, in: '$$v'}}"));
        assertTrue(missing("{$let: {vars: {v: '$absent'}, in: '$$v'}}"));
    }

    @Test
    void undefinedVariablesAndRemove() {
        final IllegalArgumentException undefined =
                assertThrows(IllegalArgumentException.class, () -> eval("'$$nope'"));
        assertFalse(undefined instanceof UnsupportedFeatureException);
        assertTrue(undefined.getMessage().contains("Use of undefined variable: nope"));
        assertTrue(missing("'$$REMOVE'"));
        assertEquals(5, eval("'$$ROOT.n'"));
        assertEquals(5, eval("'$$CURRENT.n'"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$let: {vars: {Bad: 1}, in: 1}}"));

        final Document projected = AggregationPipeline.execute(
                List.of(DOC),
                List.of(Document.parse("{$project: {n: 1, gone: {$cond: [{$gt: ['$n', 1]}, '$$REMOVE', 1]}}}")))
                .get(0);
        assertFalse(projected.containsKey("gone"));
    }

    @Test
    void fieldPathsTraverseArraysOfDocuments() {
        assertEquals(List.of(10, 4), eval("'$items.price'"));
        assertEquals(List.of("x", "y", "z"), eval("'$items.sku'"));
        assertEquals(List.of(), eval("'$nums.value'"));
    }

    @Test
    void mapFilterReduce() {
        assertEquals(List.of(2, 4, 6, 8), eval("{$map: {input: '$nums', as: 'v', in: {$multiply: ['$$v', 2]}}}"));
        assertEquals(List.of(1, 2, 3, 4), eval("{$map: {input: '$nums', in: '$$this'}}"));
        assertNull(eval("{$map: {input: '$absent', in: '$$this'}}"));
        assertNull(eval("{$map: {input: null, in: '$$this'}}"));

        assertEquals(List.of(3, 4), eval("{$filter: {input: '$nums', cond: {$gt: ['$$this', 2]}}}"));
        assertEquals(List.of(3), eval("{$filter: {input: '$nums', as: 'n', cond: {$gt: ['$$n', 2]}, limit: 1}}"));
        assertNull(eval("{$filter: {input: '$absent', cond: true}}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$filter: {input: '$n', cond: true}}"));

        assertEquals(10, eval("{$reduce: {input: '$nums', initialValue: 0, in: {$add: ['$$value', '$$this']}}}"));
        assertEquals("abc", eval("{$reduce: {input: '$tags', initialValue: '', in: {$concat: ['$$value', '$$this']}}}"));
        assertNull(eval("{$reduce: {input: '$absent', initialValue: 0, in: '$$this'}}"));
    }

    @Test
    void nestedVariableScopes() {
        // $filter inside $map: the inner $$this shadows the outer one; the named outer variable stays visible.
        assertEquals(
                List.of(List.of(2, 3, 4), List.of(3, 4), List.of(4), List.of()),
                eval("{$map: {input: '$nums', as: 'outer', in: "
                        + "{$filter: {input: '$nums', cond: {$gt: ['$$this', '$$outer']}}}}}"));
        // $let inside $reduce sees $$value and $$this.
        assertEquals(
                30,
                eval("{$reduce: {input: '$nums', initialValue: 0, in: "
                        + "{$let: {vars: {sq: {$multiply: ['$$this', '$$this']}}, in: {$add: ['$$value', '$$sq']}}}}}"));
        // Variables do not leak out of their scope.
        assertThrows(IllegalArgumentException.class,
                () -> eval("{$add: [{$let: {vars: {t: 1}, in: '$$t'}}, '$$t']}"));
    }

    // ---- arrays ----

    @Test
    void arrayElementAccess() {
        assertEquals(1, eval("{$arrayElemAt: ['$nums', 0]}"));
        assertEquals(4, eval("{$arrayElemAt: ['$nums', -1]}"));
        assertTrue(missing("{$arrayElemAt: ['$nums', 9]}"));
        assertNull(eval("{$arrayElemAt: ['$absent', 0]}"));
        assertEquals(1, eval("{$first: '$nums'}"));
        assertEquals(4, eval("{$last: '$nums'}"));
        assertNull(eval("{$first: '$absent'}"));
        assertNull(eval("{$last: null}"));
        assertTrue(missing("{$first: {$literal: []}}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$first: '$n'}"));
    }

    @Test
    void inAndIndexOfArray() {
        assertEquals(true, eval("{$in: [2, '$nums']}"));
        assertEquals(false, eval("{$in: ['q', '$tags']}"));
        assertEquals(false, eval("{$in: ['$absent', [null]]}"));
        assertEquals(true, eval("{$in: ['$nil', [null]]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$in: [1, '$absent']}"));
        assertEquals(2, eval("{$indexOfArray: ['$tags', 'c']}"));
        assertEquals(-1, eval("{$indexOfArray: ['$tags', 'a', 1]}"));
        assertEquals(-1, eval("{$indexOfArray: ['$nums', 4, 0, 3]}"));
        assertNull(eval("{$indexOfArray: ['$absent', 'a']}"));
    }

    @Test
    void sliceReverseConcatIsArray() {
        assertEquals(List.of(1, 2), eval("{$slice: ['$nums', 2]}"));
        assertEquals(List.of(3, 4), eval("{$slice: ['$nums', -2]}"));
        assertEquals(List.of(2, 3), eval("{$slice: ['$nums', 1, 2]}"));
        assertEquals(List.of(3, 4), eval("{$slice: ['$nums', -2, 5]}"));
        assertNull(eval("{$slice: ['$absent', 1]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$slice: ['$nums', 1, 0]}"));
        assertEquals(List.of(4, 3, 2, 1), eval("{$reverseArray: '$nums'}"));
        assertNull(eval("{$reverseArray: '$nil'}"));
        assertEquals(List.of("a", "b", "c", 1, 2, 3, 4), eval("{$concatArrays: ['$tags', '$nums']}"));
        assertNull(eval("{$concatArrays: ['$tags', '$absent']}"));
        assertEquals(true, eval("{$isArray: '$nums'}"));
        assertEquals(true, eval("{$isArray: [[1, 2]]}"));
        assertEquals(false, eval("{$isArray: '$absent'}"));
    }

    @Test
    void rangeAndZip() {
        assertEquals(List.of(0, 1, 2), eval("{$range: [0, 3]}"));
        assertEquals(List.of(10, 7, 4), eval("{$range: [10, 2, -3]}"));
        assertEquals(List.of(), eval("{$range: [5, 0]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$range: ['$absent', 3]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$range: [0, 3, 0]}"));
        assertEquals(
                List.of(List.of(1, "a"), List.of(2, "b"), List.of(3, "c")),
                eval("{$zip: {inputs: ['$nums', '$tags']}}"));
        assertEquals(
                List.of(List.of(1, "a"), List.of(2, "b"), List.of(3, "c"), List.of(4, "-")),
                eval("{$zip: {inputs: ['$nums', '$tags'], useLongestLength: true, defaults: [0, '-']}}"));
        assertNull(eval("{$zip: {inputs: ['$nums', '$absent']}}"));
    }

    @Test
    void objectArrayConversions() {
        assertEquals(new Document("a", 1).append("b", 2), eval("{$arrayToObject: [[['a', 1], ['b', 2]]]}"));
        assertEquals(new Document("a", 1).append("b", 3),
                eval("{$arrayToObject: {$literal: [{k: 'a', v: 1}, {k: 'b', v: 2}, {k: 'b', v: 3}]}}"));
        assertNull(eval("{$arrayToObject: '$absent'}"));
        assertEquals(
                List.of(new Document("k", "a").append("v", 1), new Document("k", "b").append("v", "two")),
                eval("{$objectToArray: '$obj'}"));
        assertNull(eval("{$objectToArray: '$nil'}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$objectToArray: '$n'}"));
    }

    @Test
    void elementsTrue() {
        assertEquals(true, eval("{$anyElementTrue: [[0, false, 1]]}"));
        assertEquals(false, eval("{$anyElementTrue: [[]]}"));
        assertEquals(false, eval("{$allElementsTrue: [[1, 0]]}"));
        assertEquals(true, eval("{$allElementsTrue: [[]]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$anyElementTrue: ['$absent']}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$allElementsTrue: [null]}"));
    }

    @Test
    void sortArray() {
        assertEquals(List.of(4, 3, 2, 1), eval("{$sortArray: {input: '$nums', sortBy: -1}}"));
        final Object sorted = eval("{$sortArray: {input: '$items', sortBy: {price: 1}}}");
        assertEquals(List.of("z", "y", "x"),
                ((List<?>) sorted).stream().map(item -> ((Document) item).getString("sku")).toList());
        assertNull(eval("{$sortArray: {input: '$absent', sortBy: 1}}"));
    }

    // ---- $switch ----

    @Test
    void switchBranchesAndDefault() {
        assertEquals("big", eval("{$switch: {branches: [{case: {$gt: ['$n', 3]}, then: 'big'}], default: 'small'}}"));
        assertEquals("small", eval("{$switch: {branches: [{case: {$gt: ['$n', 9]}, then: 'big'}], default: 'small'}}"));
        assertNull(eval("{$switch: {branches: [{case: '$absent', then: 1}], default: null}}"));
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> eval("{$switch: {branches: [{case: '$absent', then: 1}]}}"));
        assertTrue(failure.getMessage().contains("could not find a matching branch"));
    }

    // ---- arithmetic ----

    @Test
    void absCeilFloorPreserveNumericTypes() {
        assertEquals(5, eval("{$abs: -5}"));
        assertEquals(5L, eval("{$abs: {$numberLong: '-5'}}"));
        assertEquals(2.5, eval("{$abs: -2.5}"));
        assertEquals(new Decimal128(new java.math.BigDecimal("1.5")), eval("{$abs: {$numberDecimal: '-1.5'}}"));
        assertNull(eval("{$abs: null}"));
        assertNull(eval("{$abs: '$absent'}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$abs: 'x'}"));
        assertEquals(2.0, eval("{$ceil: 1.2}"));
        assertEquals(-2.0, eval("{$floor: -1.2}"));
        assertEquals(7, eval("{$ceil: 7}"));
        assertNull(eval("{$ceil: '$absent'}"));
        assertNull(eval("{$floor: null}"));
    }

    @Test
    void roundUsesHalfToEvenAndTruncDropsDigits() {
        assertEquals(10.0, eval("{$round: [10.5, 0]}"));
        assertEquals(12.0, eval("{$round: [11.5, 0]}"));
        assertEquals(1.24, eval("{$round: [1.235, 2]}"));
        assertEquals(1200, eval("{$round: [1250, -2]}"));
        assertEquals(1300L, eval("{$round: [{$numberLong: '1251'}, -2]}"));
        assertEquals(2.0, eval("{$round: 2.4}"));
        assertNull(eval("{$round: ['$absent', 1]}"));
        assertNull(eval("{$round: [1.5, null]}"));
        assertEquals(1.23, eval("{$trunc: [1.239, 2]}"));
        assertEquals(-1.0, eval("{$trunc: -1.9}"));
        assertEquals(1200, eval("{$trunc: [1299, -2]}"));
        assertNull(eval("{$trunc: null}"));
    }

    @Test
    void modPowSqrtExpLog() {
        assertEquals(1, eval("{$mod: [7, 3]}"));
        assertEquals(-1, eval("{$mod: [-7, 3]}"));
        assertEquals(1.5, eval("{$mod: [7.5, 2]}"));
        assertEquals(1L, eval("{$mod: [{$numberLong: '7'}, 3]}"));
        assertNull(eval("{$mod: ['$absent', 3]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$mod: [7, 0]}"));

        assertEquals(8, eval("{$pow: [2, 3]}"));
        assertEquals(4294967296L, eval("{$pow: [2, 32]}"));
        assertEquals(0.25, eval("{$pow: [2, -2]}"));
        assertEquals(6.25, eval("{$pow: [2.5, 2]}"));
        assertNull(eval("{$pow: [null, 2]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$pow: [0, -1]}"));

        assertEquals(3.0, eval("{$sqrt: 9}"));
        assertNull(eval("{$sqrt: '$absent'}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$sqrt: -1}"));
        assertEquals(1.0, eval("{$exp: 0}"));
        assertNull(eval("{$exp: null}"));
        assertEquals(0.0, eval("{$ln: 1}"));
        assertNull(eval("{$ln: '$absent'}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$ln: 0}"));
        assertEquals(2.0, eval("{$log10: 100}"));
        assertNull(eval("{$log10: null}"));
        assertEquals(3.0, (Double) eval("{$log: [8, 2]}"), 1e-12);
    }

    @Test
    void arrayReducingNumericExpressions() {
        assertEquals(14, eval("{$sum: '$items.price'}"));
        assertEquals(6, eval("{$sum: [1, 2, 3, 'x']}"));
        assertEquals(0, eval("{$sum: '$absent'}"));
        assertEquals(2.5, eval("{$avg: '$nums'}"));
        assertNull(eval("{$avg: '$absent'}"));
        assertEquals(Math.sqrt(1.25), (Double) eval("{$stdDevPop: '$nums'}"), 1e-12);
        assertEquals(Math.sqrt(5.0 / 3.0), (Double) eval("{$stdDevSamp: '$nums'}"), 1e-12);
        assertNull(eval("{$stdDevPop: '$absent'}"));
        assertNull(eval("{$stdDevSamp: [1]}"));
    }

    // ---- conversion ----

    @Test
    void toNumericConversions() {
        assertEquals(42, eval("{$toInt: '42'}"));
        assertEquals(3, eval("{$toInt: 3.9}"));
        assertEquals(1, eval("{$toInt: true}"));
        assertNull(eval("{$toInt: null}"));
        assertNull(eval("{$toInt: '$absent'}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$toInt: 'abc'}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$toInt: {$numberLong: '9999999999'}}"));

        assertEquals(9999999999L, eval("{$toLong: '9999999999'}"));
        assertEquals(1706697000000L, eval("{$toLong: '$when'}"));
        assertNull(eval("{$toLong: '$absent'}"));

        assertEquals(1.5, eval("{$toDouble: '1.5'}"));
        assertEquals(5.0, eval("{$toDouble: '$n'}"));
        assertNull(eval("{$toDouble: null}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$toDouble: '1.5x'}"));

        assertEquals(Decimal128.parse("2.50"), eval("{$toDecimal: '2.50'}"));
        assertEquals(new Decimal128(5), eval("{$toDecimal: '$n'}"));
        assertNull(eval("{$toDecimal: '$absent'}"));
    }

    @Test
    void toBoolObjectIdDateConversions() {
        assertEquals(false, eval("{$toBool: 0}"));
        assertEquals(true, eval("{$toBool: ''}"));
        assertEquals(true, eval("{$toBool: 2.5}"));
        assertNull(eval("{$toBool: null}"));
        assertNull(eval("{$toBool: '$absent'}"));

        assertEquals(new ObjectId("5ab9cbfa31c2ab715d42129e"), eval("{$toObjectId: '5ab9cbfa31c2ab715d42129e'}"));
        assertNull(eval("{$toObjectId: '$absent'}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$toObjectId: 'nope'}"));

        assertEquals(date("2018-03-03T00:00:00Z"), eval("{$toDate: '2018-03-03'}"));
        assertEquals(date("2018-03-03T04:00:00Z"), eval("{$toDate: '2018-03-03T09:00:00+05:00'}"));
        assertEquals(new Date(1000L), eval("{$toDate: {$numberLong: '1000'}}"));
        assertNull(eval("{$toDate: null}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$toDate: 5}"));
    }

    @Test
    void convertWithOnErrorOnNullAndIsNumber() {
        assertEquals(12, eval("{$convert: {input: '12', to: 'int'}}"));
        assertEquals(12L, eval("{$convert: {input: '12', to: 18}}"));
        assertEquals("5", eval("{$convert: {input: '$n', to: 'string'}}"));
        assertEquals(-1, eval("{$convert: {input: 'abc', to: 'int', onError: -1}}"));
        assertEquals("none", eval("{$convert: {input: '$absent', to: 'int', onNull: 'none'}}"));
        assertNull(eval("{$convert: {input: null, to: 'int'}}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$convert: {input: 'abc', to: 'int'}}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$convert: {input: 1, to: 'nope', onError: 0}}"));

        assertEquals(true, eval("{$isNumber: '$n'}"));
        assertEquals(true, eval("{$isNumber: {$numberDecimal: '1'}}"));
        assertEquals(false, eval("{$isNumber: '5'}"));
        assertEquals(false, eval("{$isNumber: '$absent'}"));
        assertEquals(false, eval("{$isNumber: null}"));
    }

    // ---- strings ----

    @Test
    void regexOperators() {
        assertEquals(true, eval("{$regexMatch: {input: '$name', regex: 'hello', options: 'i'}}"));
        assertEquals(false, eval("{$regexMatch: {input: '$name', regex: 'hello'}}"));
        assertEquals(true, eval("{$regexMatch: {input: '$name', regex: {$regularExpression: {pattern: 'WORLD', options: 'i'}}}}"));
        assertEquals(false, eval("{$regexMatch: {input: '$absent', regex: 'a'}}"));
        assertEquals(
                new Document("match", "World").append("idx", 8).append("captures", List.of("W")),
                eval("{$regexFind: {input: '$name', regex: '(W)orld'}}"));
        assertNull(eval("{$regexFind: {input: '$name', regex: 'zzz'}}"));
        assertNull(eval("{$regexFind: {input: null, regex: 'a'}}"));
        final List<?> all = (List<?>) eval("{$regexFindAll: {input: 'a1b22c333', regex: '[0-9]+'}}");
        assertEquals(List.of("1", "22", "333"), all.stream().map(m -> ((Document) m).getString("match")).toList());
        assertEquals(List.of(), eval("{$regexFindAll: {input: '$absent', regex: 'a'}}"));
        assertEquals(true, eval("{$regexMatch: {input: 'a\\nb', regex: '^b', options: 'm'}}"));
        assertEquals(true, eval("{$regexMatch: {input: 'a\\nb', regex: 'a.b', options: 's'}}"));
        assertEquals(true, eval("{$regexMatch: {input: 'ab', regex: 'a b # spaced', options: 'x'}}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$regexMatch: {input: 5, regex: 'a'}}"));
    }

    @Test
    void replaceAndTrimVariants() {
        assertEquals("b-a-b", eval("{$replaceOne: {input: 'a-a-b', find: 'a', replacement: 'b'}}"));
        assertEquals("b-b-b", eval("{$replaceAll: {input: 'a-a-b', find: 'a', replacement: 'b'}}"));
        assertNull(eval("{$replaceOne: {input: '$absent', find: 'a', replacement: 'b'}}"));
        assertNull(eval("{$replaceAll: {input: 'abc', find: null, replacement: 'b'}}"));
        assertEquals("Hello World  ", eval("{$ltrim: {input: '$name'}}"));
        assertEquals("  Hello World", eval("{$rtrim: {input: '$name'}}"));
        assertEquals("ello World  ", eval("{$ltrim: {input: '$name', chars: ' H'}}"));
        assertEquals("xxab", eval("{$rtrim: {input: 'xxabyy', chars: 'y'}}"));
        assertNull(eval("{$ltrim: {input: '$absent'}}"));
        assertNull(eval("{$rtrim: {input: null}}"));
    }

    @Test
    void indexOfStrcasecmpAndSubstr() {
        assertEquals(2, eval("{$indexOfCP: ['cafés', 'f']}"));
        assertEquals(4, eval("{$indexOfCP: ['cafés', 's']}"));
        assertEquals(5, eval("{$indexOfBytes: ['cafés', 's']}"));
        assertEquals(-1, eval("{$indexOfCP: ['abc', 'a', 1]}"));
        assertNull(eval("{$indexOfCP: ['$absent', 'a']}"));
        assertEquals(0, eval("{$strcasecmp: ['Hello', 'hELLO']}"));
        assertEquals(-1, eval("{$strcasecmp: ['a', 'B']}"));
        assertEquals(1, eval("{$strcasecmp: ['a', '$absent']}"));
        assertEquals(0, eval("{$strcasecmp: [null, '']}"));
        assertEquals("ell", eval("{$substrBytes: ['hello', 1, 3]}"));
        assertEquals("llo", eval("{$substr: ['hello', 2, -1]}"));
        assertEquals("", eval("{$substrBytes: ['$absent', 0, 2]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$substrBytes: ['é', 1, 1]}"));
        assertEquals(6, eval("{$strLenBytes: 'cafés'}"));
    }

    // ---- sets ----

    @Test
    void setOperators() {
        assertEquals(List.of(1, 2, 3), eval("{$setUnion: [[1, 2, 2], [3, 1]]}"));
        assertNull(eval("{$setUnion: [[1], '$absent']}"));
        assertEquals(List.of(2, 3), eval("{$setIntersection: ['$nums', [3, 2, 9]]}"));
        assertNull(eval("{$setIntersection: ['$nums', null]}"));
        assertEquals(List.of(1, 4), eval("{$setDifference: ['$nums', [2, 3]]}"));
        assertNull(eval("{$setDifference: ['$absent', [2, 3]]}"));
        assertEquals(true, eval("{$setEquals: [[1, 2, 2], [2, 1]]}"));
        assertEquals(false, eval("{$setEquals: [[1], [1, 2]]}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$setEquals: [[1], '$absent']}"));
        assertEquals(true, eval("{$setIsSubset: [[1, 2], '$nums']}"));
        assertEquals(false, eval("{$setIsSubset: [[9], '$nums']}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$setIsSubset: [null, '$nums']}"));
    }

    // ---- dates ----

    @Test
    void dateAddSubtract() {
        assertEquals(date("2024-02-29T10:30:00Z"), eval("{$dateAdd: {startDate: '$when', unit: 'month', amount: 1}}"));
        assertEquals(date("2024-01-31T13:30:00Z"), eval("{$dateAdd: {startDate: '$when', unit: 'hour', amount: 3}}"));
        assertEquals(date("2024-01-24T10:30:00Z"), eval("{$dateSubtract: {startDate: '$when', unit: 'week', amount: 1}}"));
        assertEquals(date("2023-01-31T10:30:00Z"), eval("{$dateSubtract: {startDate: '$when', unit: 'year', amount: 1}}"));
        assertNull(eval("{$dateAdd: {startDate: '$absent', unit: 'day', amount: 1}}"));
        assertNull(eval("{$dateSubtract: {startDate: '$when', unit: 'day', amount: null}}"));
        // Day units follow the zone's calendar across a DST change.
        assertEquals(date("2024-03-10T16:00:00Z"),
                eval("{$dateAdd: {startDate: {$date: '2024-03-09T17:00:00Z'}, unit: 'day', amount: 1, timezone: 'America/New_York'}}"));
    }

    @Test
    void dateDiffCountsBoundaries() {
        assertEquals(1L, eval("{$dateDiff: {startDate: {$date: '2020-12-31T23:00:00Z'}, endDate: {$date: '2021-01-01T01:00:00Z'}, unit: 'year'}}"));
        assertEquals(2L, eval("{$dateDiff: {startDate: {$date: '2024-01-31T00:00:00Z'}, endDate: {$date: '2024-03-01T00:00:00Z'}, unit: 'month'}}"));
        assertEquals(-3L, eval("{$dateDiff: {startDate: {$date: '2024-01-04T00:00:00Z'}, endDate: {$date: '2024-01-01T12:00:00Z'}, unit: 'day'}}"));
        assertEquals(90L, eval("{$dateDiff: {startDate: {$date: '2024-01-01T00:00:00Z'}, endDate: {$date: '2024-01-01T01:30:59Z'}, unit: 'minute'}}"));
        // 2024-01-06 is a Saturday, 2024-01-07 a Sunday.
        assertEquals(1L, eval("{$dateDiff: {startDate: {$date: '2024-01-06T00:00:00Z'}, endDate: {$date: '2024-01-07T00:00:00Z'}, unit: 'week'}}"));
        assertEquals(0L, eval("{$dateDiff: {startDate: {$date: '2024-01-06T00:00:00Z'}, endDate: {$date: '2024-01-07T00:00:00Z'}, unit: 'week', startOfWeek: 'monday'}}"));
        assertEquals(1L, eval("{$dateDiff: {startDate: {$date: '2024-01-01T23:30:00Z'}, endDate: {$date: '2024-01-02T00:30:00Z'}, unit: 'day', timezone: 'UTC'}}"));
        assertEquals(0L, eval("{$dateDiff: {startDate: {$date: '2024-01-01T23:30:00Z'}, endDate: {$date: '2024-01-02T00:30:00Z'}, unit: 'day', timezone: '+05:00'}}"));
        assertNull(eval("{$dateDiff: {startDate: '$absent', endDate: '$when', unit: 'day'}}"));
        assertThrows(IllegalArgumentException.class,
                () -> eval("{$dateDiff: {startDate: '$when', endDate: '$when', unit: 'fortnight'}}"));
    }

    @Test
    void dateFromStringFormatsAndFallbacks() {
        assertEquals(date("2017-02-08T12:10:40.787Z"), eval("{$dateFromString: {dateString: '2017-02-08T12:10:40.787'}}"));
        assertEquals(date("2017-02-08T17:10:40Z"),
                eval("{$dateFromString: {dateString: '2017-02-08T12:10:40', timezone: 'America/New_York'}}"));
        assertEquals(date("2017-02-08T07:10:40Z"), eval("{$dateFromString: {dateString: '2017-02-08T12:10:40+05:00'}}"));
        assertEquals(date("2017-02-08T00:00:00Z"),
                eval("{$dateFromString: {dateString: '08/02/2017', format: '%d/%m/%Y'}}"));
        assertEquals(date("2017-02-08T12:10:00Z"),
                eval("{$dateFromString: {dateString: '2017-02-08 14:10 +0200', format: '%Y-%m-%d %H:%M %z'}}"));
        assertNull(eval("{$dateFromString: {dateString: '$absent'}}"));
        assertEquals("none", eval("{$dateFromString: {dateString: null, onNull: 'none'}}"));
        assertEquals("bad", eval("{$dateFromString: {dateString: 'not a date', onError: 'bad'}}"));
        assertThrows(IllegalArgumentException.class, () -> eval("{$dateFromString: {dateString: 'not a date'}}"));
        assertThrows(IllegalArgumentException.class,
                () -> eval("{$dateFromString: {dateString: '2017-02-08T12:10:40Z', timezone: 'Asia/Seoul'}}"));
    }

    @Test
    void dateFromPartsAndToParts() {
        assertEquals(date("2024-02-29T10:30:00Z"), eval("{$dateFromParts: {year: 2024, month: 2, day: 29, hour: 10, minute: 30}}"));
        assertEquals(date("2025-02-01T00:00:00Z"), eval("{$dateFromParts: {year: 2024, month: 14}}"));
        assertEquals(date("2024-01-01T00:00:00Z"), eval("{$dateFromParts: {isoWeekYear: 2024, isoWeek: 1, isoDayOfWeek: 1}}"));
        assertEquals(date("2024-01-01T03:00:00Z"), eval("{$dateFromParts: {year: 2024, timezone: '-03:00'}}"));
        assertNull(eval("{$dateFromParts: {year: '$absent'}}"));
        assertNull(eval("{$dateFromParts: {year: 2024, month: null}}"));

        assertEquals(
                Document.parse("{year: 2024, month: 1, day: 31, hour: 19, minute: 30, second: 0, millisecond: 0}"),
                eval("{$dateToParts: {date: '$when', timezone: 'Asia/Seoul'}}"));
        assertEquals(
                Document.parse("{isoWeekYear: 2024, isoWeek: 5, isoDayOfWeek: 3, hour: 10, minute: 30, second: 0, millisecond: 0}"),
                eval("{$dateToParts: {date: '$when', iso8601: true}}"));
        assertNull(eval("{$dateToParts: {date: '$absent'}}"));
    }

    // ---- objects ----

    @Test
    void getSetUnsetField() {
        assertEquals("two", eval("{$getField: {field: 'b', input: '$obj'}}"));
        assertEquals(5, eval("{$getField: 'n'}"));
        assertTrue(missing("{$getField: {field: 'zz', input: '$obj'}}"));
        assertNull(eval("{$getField: {field: 'a', input: '$absent'}}"));
        assertEquals(1, eval(new Document("a.b", 1), "{$getField: {$literal: 'a.b'}}"));
        assertEquals(new Document("a", 1).append("b", "two").append("c", 3),
                eval("{$setField: {field: 'c', input: '$obj', value: 3}}"));
        assertEquals(new Document("b", "two"), eval("{$setField: {field: 'a', input: '$obj', value: '$$REMOVE'}}"));
        assertNull(eval("{$setField: {field: 'a', input: '$absent', value: 1}}"));
        assertEquals(new Document("a", 1), eval("{$unsetField: {field: 'b', input: '$obj'}}"));
        assertNull(eval("{$unsetField: {field: 'b', input: null}}"));
    }

    // ---- $group accumulators ----

    @Test
    void groupCountAndStandardDeviation() {
        final List<Document> grouped = AggregationPipeline.execute(
                List.of(
                        new Document("g", "a").append("v", 2),
                        new Document("g", "a").append("v", 4),
                        new Document("g", "a").append("v", "skip"),
                        new Document("g", "a").append("v", 6),
                        new Document("g", "b").append("v", 1),
                        new Document("g", "c")),
                List.of(
                        Document.parse("{$group: {_id: '$g', count: {$count: {}}, "
                                + "pop: {$stdDevPop: '$v'}, samp: {$stdDevSamp: '$v'}}}"),
                        Document.parse("{$sort: {_id: 1}}")));
        assertEquals(3, grouped.size());
        assertEquals(4, grouped.get(0).get("count"));
        assertEquals(Math.sqrt(8.0 / 3.0), grouped.get(0).getDouble("pop"), 1e-12);
        assertEquals(2.0, grouped.get(0).getDouble("samp"), 1e-12);
        assertEquals(0.0, grouped.get(1).getDouble("pop"), 1e-12);
        assertNull(grouped.get(1).get("samp"));
        assertNull(grouped.get(2).get("pop"));
        assertThrows(IllegalArgumentException.class, () -> AggregationPipeline.execute(
                List.of(new Document("g", 1)),
                List.of(Document.parse("{$group: {_id: null, c: {$count: 1}}}"))));
    }

    @Test
    void unknownOperatorsStillReportUnsupportedFeature() {
        final UnsupportedFeatureException unsupported =
                assertThrows(UnsupportedFeatureException.class, () -> eval("{$function: {body: 'x', args: [], lang: 'js'}}"));
        assertEquals("aggregation.expression.$function", unsupported.featureKey());
        assertInstanceOf(UnsupportedFeatureException.class,
                assertThrows(IllegalArgumentException.class, () -> eval("'$$SEARCH_META'")));
    }
}
