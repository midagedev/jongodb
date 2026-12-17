package org.jongodb.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.junit.jupiter.api.Test;

/** Update paths, operators and upserts; the expected documents and error codes were read from MongoDB 7.0. */
class UpdatePathTest {
    private static final JsonWriterSettings EXTENDED =
            JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();

    @Test
    void positionalOperatorUpdatesTheElementTheQueryMatched() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertUpdates(stored, "{a: 2}", "{$set: {'a.$': 9}}",
                "{_id: 1, a: [1, 9, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{a: {$gt: 1}}", "{$inc: {'a.$': 10}}",
                "{_id: 1, a: [1, 12, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{'d.x': 2}", "{$set: {'d.$.x': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 9, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{d: {$elemMatch: {x: 2, y: 4}}}", "{$push: {'d.$.y': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4, 9]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{'d.y': 4}", "{$unset: {'d.$.y': 1}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{a: {$elemMatch: {$gte: 2, $lt: 4}}}", "{$mul: {'a.$': 2}}",
                "{_id: 1, a: [1, 4, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{a: {$in: [3, 7]}}", "{$set: {'a.$': 0}}",
                "{_id: 1, a: [1, 2, 0, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{'d.x': 2}", "{$unset: {'d.$': 1}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, null, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{a: 3}", "{$set: {'b.$': 7}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6, 7], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{a: 2}", "{$set: {'z.$': 7}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: [], z: {'1': 7}}");
        assertUpdates(stored, "{'d.1.y': 4}", "{$set: {'d.1.y.$': 0}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 0]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
    }

    @Test
    void positionalOperatorFollowsPredicatesInsideLogicalOperators() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertUpdates(stored, "{$and: [{_id: 1}, {a: 3}]}", "{$set: {'a.$': 9}}",
                "{_id: 1, a: [1, 2, 9, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{$and: [{'d.x': {$gte: 2}}, {s: 5}]}", "{$set: {'d.$.x': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 9, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{$or: [{a: 3}]}", "{$set: {'a.$': 9}}",
                "{_id: 1, a: [1, 2, 9, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{$or: [{a: 3}, {a: 8}]}", "{$set: {'a.$': 9}}",
                "{_id: 1, a: [1, 2, 9, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{a: 1, 'd.x': 2}", "{$set: {'b.$': 0}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 0], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{'d.x': 1, a: {$gt: 2}}", "{$set: {'a.$': 0}}",
                "{_id: 1, a: [1, 2, 0, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{a: {$all: [3, 2]}}", "{$set: {'a.$': 0}}",
                "{_id: 1, a: [1, 0, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
    }

    @Test
    void positionalOperatorWithoutMatchedElementIsRejected() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertFails(2, stored, "{_id: 1}", "{$set: {'a.$': 9}}");
        assertFails(2, stored, "{$or: [{a: 3}, {s: 5}]}", "{$set: {'a.$': 9}}");
        assertFails(2, stored, "{a: {$ne: 77}}", "{$set: {'a.$': 9}}");
        assertFails(2, stored, "{a: [1, 2, 3, 2]}", "{$set: {'a.$': 9}}");
        assertFails(2, stored, "{a: {$size: 4}}", "{$set: {'a.$': 9}}");
        assertFails(2, stored, "{'a.1': 2}", "{$set: {'a.$': 9}}");
        assertFails(2, stored, "{a: 2}", "{$set: {'$': 9}}");
        assertFails(2, stored, "{'d.y': 3}", "{$set: {'d.$.y.$': 9}}");
        assertFails(28, stored, "{a: 2}", "{$set: {'s.$': 9}}");
    }

    @Test
    void allPositionalOperatorUpdatesEveryElement() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertUpdates(stored, "{}", "{$inc: {'a.$[]': 1}}",
                "{_id: 1, a: [2, 3, 4, 3], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'d.$[].y.$[]': 0}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [0, 0]}, {x: 2, y: [0, 0]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$push: {'n.$[]': 7}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2, 7], [3, 7]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$unset: {'d.$[].x': 1}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{y: [1, 2]}, {y: [3, 4]}, {y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUnchanged(stored, "{}", "{$set: {'e.$[]': 1}}");
        assertUpdates(stored, "{}", "{$pop: {'d.$[].y': 1}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1]}, {x: 2, y: [3]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$bit: {'a.$[]': {xor: 1}}}",
                "{_id: 1, a: [0, 3, 2, 3], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{'d.x': 2}", "{$min: {'d.$.y.$[]': 0}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [0, 0]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertFails(2, stored, "{}", "{$set: {'zz.$[]': 1}}");
        assertFails(2, stored, "{}", "{$set: {'s.$[]': 1}}");
        assertFails(2, stored, "{}", "{$unset: {'zz.$[]': 1}}");
    }

    @Test
    void filteredPositionalOperatorUpdatesMatchingElements() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertUpdates(stored, "{}", "{$set: {'a.$[i]': 0}}", "[{i: {$gte: 2}}]",
                "{_id: 1, a: [1, 0, 0, 0], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$inc: {'d.$[i].x': 5}}", "[{'i.x': 2}]",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 7, y: [3, 4]}, {x: 7, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'d.$[i].y.$[j]': 0}}", "[{'i.x': 2}, {j: {$gt: 3}}]",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 0]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'n.$[i].$[j]': 0}}", "[{i: 1}, {j: {$ne: 1}}]",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 0], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'d.$[i].hit': 1}}", "[{$or: [{'i.x': 1}, {'i.y': 4}]}]",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2], hit: 1}, {x: 2, y: [3, 4], hit: 1}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'d.$[i].hit': 1}}", "[{$and: [{'i.x': 2}, {'i.y': 4}]}]",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4], hit: 1}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'d.$[i].hit': 1}}", "[{'i.x': 2, 'i.y': {$size: 0}}]",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: [], hit: 1}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$pull: {'d.$[i].y': {$gte: 2}}}", "[{'i.x': 1}]",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$addToSet: {'d.$[].y': 2}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4, 2]}, {x: 2, y: [2]}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$unset: {'a.$[i]': 1}}", "[{i: 2}]",
                "{_id: 1, a: [1, null, 3, null], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'a.$[i]': 0}, $inc: {'d.$[i].x': 1}}", "[{i: {$gte: 3}}]",
                "{_id: 1, a: [1, 2, 0, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUnchanged(stored, "{}", "{$set: {'a.$[i]': 0}}", "[{i: 99}]");
        assertUpdates(stored, "{a: 2}", "{$set: {'a.$[i]': 0, 'b.$': 8}}", "[{i: 3}]",
                "{_id: 1, a: [1, 2, 0, 2], b: [5, 8], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
    }

    @Test
    void arrayFiltersAreValidated() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertFails(2, stored, "{}", "{$set: {'a.$[i]': 0}}");
        assertFails(2, stored, "{}", "{$set: {'a.$[i]': 0}}", "[{j: 1}]");
        assertFails(9, stored, "{}", "{$set: {'a.$[i]': 0}}", "[{i: 1}, {j: 1}]");
        assertFails(9, stored, "{}", "{$set: {'a.$[i]': 0}}", "[{i: 1}, {i: 2}]");
        assertFails(9, stored, "{}", "{$set: {'a.$[i]': 0}}", "[{i: 1, j: 2}]");
        assertFails(2, stored, "{}", "{$set: {'a.$[I]': 0}}", "[{I: 1}]");
        assertFails(9, stored, "{}", "{$set: {'a.$[i]': 0}}", "[{}]");
        assertFails(9, stored, "{}", "{$set: {s: 0}}", "[{i: 1}]");
        assertFails(2, stored, "{}", "{$set: {'s.$[i]': 0}}", "[{i: 1}]");
        assertFails(2, stored, "{_id: 77}", "{$set: {'a.$[i]': 0}}");
    }

    @Test
    void numericSegmentsIndexArraysAndNameFieldsInDocuments() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertUpdates(stored, "{}", "{$set: {'a.1': 9}}",
                "{_id: 1, a: [1, 9, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'b.4': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6, null, null, 9], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'b.3.x': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6, null, {x: 9}], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'o.0': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1, '0': 9}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'w.0': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: [], w: {'0': 9}}");
        assertUpdates(stored, "{}", "{$push: {'b.3': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6, null, [9]], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUpdates(stored, "{}", "{$set: {'d.1.y.0': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [9, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertFails(34, stored, "{}", "{$set: {'b.1500003': 9}}");
        assertFails(28, stored, "{}", "{$set: {'a.x': 9}}");
        assertFails(28, stored, "{}", "{$set: {'a.-1': 9}}");
        assertFails(28, stored, "{}", "{$set: {'s.x': 9}}");
        assertUpdates(stored, "{}", "{$inc: {'b.2': 9}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6, 9], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
    }

    @Test
    void unsetOfAnArrayElementLeavesNull() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertUpdates(stored, "{}", "{$unset: {'a.1': 1}}",
                "{_id: 1, a: [1, null, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUnchanged(stored, "{}", "{$unset: {'a.9': 1}}");
        assertUpdates(stored, "{}", "{$unset: {'d.0.x': 1}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertUnchanged(stored, "{}", "{$unset: {'s.x': 1}}");
        assertUpdates(stored, "{}", "{$unset: {'n.0.1': 1, 'n.1': 1}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, null], null], o: {k: 1}, s: 5, e: []}");
    }

    @Test
    void newFieldsAreAddedInNumericThenLexicographicOrder() {
        final String stored = "{_id: 1, m: 1}";
        assertUpdates(stored, "{}", "{$set: {z: 1, b: 1, A: 1}}",
                "{_id: 1, m: 1, A: 1, b: 1, z: 1}");
        assertUpdates(stored, "{}", "{$set: {z: 1}, $inc: {b: 1}, $push: {c: 1}}",
                "{_id: 1, m: 1, b: 1, c: [1], z: 1}");
        assertUpdates(stored, "{}", "{$set: {'o.10': 1, 'o.2': 1, 'o.a': 1, 'o.1a': 1}}",
                "{_id: 1, m: 1, o: {'2': 1, '10': 1, '1a': 1, a: 1}}");
        assertUpdates(stored, "{}", "{$set: {z: 1, m: 2, 'a.b': 1}}",
                "{_id: 1, m: 2, a: {b: 1}, z: 1}");
        assertUpdates(stored, "{}", "{$rename: {m: 'b'}, $set: {z: 1, a: 1}}",
                "{_id: 1, a: 1, b: 1, z: 1}");
    }

    @Test
    void bitAppliesAndOrXor() {
        final String stored = "{_id: 1, i: 13, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 2]}";
        assertUpdates(stored, "{}", "{$bit: {i: {and: 10}}}",
                "{_id: 1, i: 8, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 2]}");
        assertUpdates(stored, "{}", "{$bit: {i: {or: 2}}}",
                "{_id: 1, i: 15, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 2]}");
        assertUpdates(stored, "{}", "{$bit: {i: {xor: 5}}}",
                "{_id: 1, i: 8, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 2]}");
        assertUpdates(stored, "{}", "{$bit: {l: {and: 10}}}",
                "{_id: 1, i: 13, l: {$numberLong: '8'}, d: 1.5, nul: null, a: [1, 2]}");
        assertUpdates(stored, "{}", "{$bit: {i: {or: {$numberLong: '16'}}}}",
                "{_id: 1, i: {$numberLong: '29'}, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 2]}");
        assertUpdates(stored, "{}", "{$bit: {i: {and: 12, or: 1, xor: 2}}}",
                "{_id: 1, i: 15, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 2]}");
        assertUpdates(stored, "{}", "{$bit: {m: {or: 5}}}",
                "{_id: 1, i: 13, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 2], m: 5}");
        assertUpdates(stored, "{}", "{$bit: {m: {and: 5}}}",
                "{_id: 1, i: 13, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 2], m: 0}");
        assertUnchanged(stored, "{}", "{$bit: {i: {or: 1}}}");
        assertUpdates(stored, "{}", "{$bit: {'a.1': {or: 1}}}",
                "{_id: 1, i: 13, l: {$numberLong: '13'}, d: 1.5, nul: null, a: [1, 3]}");
        assertFails(2, stored, "{}", "{$bit: {d: {or: 1}}}");
        assertFails(2, stored, "{}", "{$bit: {nul: {or: 1}}}");
        assertFails(2, stored, "{}", "{$bit: {i: {or: 1.5}}}");
        assertFails(2, stored, "{}", "{$bit: {i: {not: 1}}}");
        assertFails(2, stored, "{}", "{$bit: {i: {}}}");
        assertFails(2, stored, "{}", "{$bit: {i: 1}}");
    }

    @Test
    void idIsImmutableUnlessTheValueStaysTheSame() {
        final String stored = "{_id: 1, a: 2}";
        assertUnchanged(stored, "{}", "{$set: {_id: 1}}");
        assertUpdates(stored, "{}", "{$set: {_id: 1, a: 3}}",
                "{_id: 1, a: 3}");
        assertUnchanged(stored, "{}", "{$inc: {_id: 0}}");
        assertUnchanged(stored, "{}", "{$min: {_id: 5}}");
        assertFails(66, stored, "{}", "{$set: {_id: 2}}");
        assertFails(66, stored, "{}", "{$set: {_id: 1.0}}");
        assertFails(66, stored, "{}", "{$unset: {_id: 1}}");
        assertFails(66, stored, "{}", "{$inc: {_id: 1}}");
        assertFails(66, stored, "{}", "{$rename: {a: '_id'}}");
        assertFails(66, stored, "{}", "{$rename: {_id: 'b'}}");
        assertFails(66, stored, "{}", "{_id: 2, b: 1}");
        assertUpdates(stored, "{}", "{b: 1, _id: 1}",
                "{_id: 1, b: 1}");
        assertUpdates(stored, "{}", "{_id: 1.0, b: 1}",
                "{_id: 1.0, b: 1}");
        assertUpdates(stored, "{}", "{}",
                "{_id: 1}");
    }

    @Test
    void pushModifiersFollowTheServer() {
        final String stored = "{_id: 1, a: [3, 1, 2], m: [{k: 2}, 5, {j: 0}, 's', {k: 1}, [{k: 0}]], s: 5}";
        assertUpdates(stored, "{}", "{$push: {m: {$each: [], $sort: {k: 1}}}}",
                "{_id: 1, a: [3, 1, 2], m: [5, {j: 0}, 's', [{k: 0}], {k: 1}, {k: 2}], s: 5}");
        assertUpdates(stored, "{}", "{$push: {m: {$each: [{k: 3}], $sort: {k: -1}}}}",
                "{_id: 1, a: [3, 1, 2], m: [{k: 3}, {k: 2}, {k: 1}, 5, {j: 0}, 's', [{k: 0}]], s: 5}");
        assertUpdates(stored, "{}", "{$push: {m: {$each: [], $sort: 1}}}",
                "{_id: 1, a: [3, 1, 2], m: [5, 's', {j: 0}, {k: 1}, {k: 2}, [{k: 0}]], s: 5}");
        assertUpdates(stored, "{}", "{$push: {a: {$sort: 1, $each: [0], $slice: 2}}}",
                "{_id: 1, a: [0, 1], m: [{k: 2}, 5, {j: 0}, 's', {k: 1}, [{k: 0}]], s: 5}");
        assertUpdates(stored, "{}", "{$push: {a: {$each: [7, 8], $position: 1, $slice: -3}}}",
                "{_id: 1, a: [8, 1, 2], m: [{k: 2}, 5, {j: 0}, 's', {k: 1}, [{k: 0}]], s: 5}");
        assertUpdates(stored, "{}", "{$push: {a: {$slice: 1}}}",
                "{_id: 1, a: [3, 1, 2, {$slice: 1}], m: [{k: 2}, 5, {j: 0}, 's', {k: 1}, [{k: 0}]], s: 5}");
        assertUpdates(stored, "{}", "{$push: {z: {$each: []}}}",
                "{_id: 1, a: [3, 1, 2], m: [{k: 2}, 5, {j: 0}, 's', {k: 1}, [{k: 0}]], s: 5, z: []}");
        assertFails(2, stored, "{}", "{$push: {a: {$each: [1], $foo: 1}}}");
        assertFails(2, stored, "{}", "{$push: {a: {$each: 1}}}");
        assertFails(2, stored, "{}", "{$push: {a: {$each: [1], $slice: 1.5}}}");
        assertFails(2, stored, "{}", "{$push: {a: {$each: [1], $sort: 2}}}");
        assertFails(2, stored, "{}", "{$push: {s: 1}}");
        assertUpdates(stored, "{}", "{$addToSet: {a: {$each: [1, 4, 4]}}}",
                "{_id: 1, a: [3, 1, 2, 4], m: [{k: 2}, 5, {j: 0}, 's', {k: 1}, [{k: 0}]], s: 5}");
        assertFails(14, stored, "{}", "{$addToSet: {a: {$each: 1}}}");
    }

    @Test
    void conflictingPathsAreRejected() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertFails(40, stored, "{_id: 77}", "{$set: {o: 1}, $inc: {'o.k': 1}}");
        assertFails(40, stored, "{}", "{$set: {'a.$[]': 1, 'a.0': 1}}");
        assertFails(40, stored, "{}", "{$set: {'d.$[].x': 1, 'd.0.y': 1}}");
        assertFails(40, stored, "{}", "{$set: {'d.$[].x': 1, 'd.$[i].x': 2}}", "[{'i.x': 2}]");
        assertFails(40, stored, "{a: 2}", "{$set: {'a.$': 1, 'a.1': 1}}");
        assertUpdates(stored, "{'d.x': 2}", "{$set: {'d.$.x': 1, 'd.1.z': 1}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 1, y: [3, 4], z: 1}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
        assertFails(40, stored, "{}", "{$set: {'o.k': 1}, $unset: {'o.k': 1}}");
        assertFails(40, stored, "{}", "{$rename: {s: 't'}, $set: {t: 1}}");
        assertUpdates(stored, "{}", "{$set: {'d.$[i].h': 1, 'd.$[j].g': 2}}", "[{'i.x': 2}, {'j.y': 4}]",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4], g: 2, h: 1}, {x: 2, y: [], h: 1}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}");
    }

    @Test
    void renameRejectsArraysAndDynamicPaths() {
        final String stored =
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, s: 5, e: []}";
        assertUpdates(stored, "{}", "{$rename: {'o.k': 'p.q'}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {}, s: 5, e: [], p: {q: 1}}");
        assertUpdates(stored, "{}", "{$rename: {s: 'o.s'}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1, s: 5}, e: []}");
        assertUpdates(stored, "{}", "{$rename: {s: 'e'}}",
                "{_id: 1, a: [1, 2, 3, 2], b: [5, 6], d: [{x: 1, y: [1, 2]}, {x: 2, y: [3, 4]}, {x: 2, y: []}], n: [[1, 2], [3]], o: {k: 1}, e: 5}");
        assertFails(2, stored, "{}", "{$rename: {'a.0': 'z'}}");
        assertFails(2, stored, "{}", "{$rename: {s: 'a.0'}}");
        assertFails(28, stored, "{}", "{$rename: {'d.x': 'z'}}");
        assertFails(2, stored, "{}", "{$rename: {s: 'a.$[]'}}");
        assertFails(2, stored, "{}", "{$rename: {'a.$': 'z'}}");
        assertFails(2, stored, "{}", "{$rename: {s: 's'}}");
        assertUnchanged(stored, "{}", "{$rename: {zz: 'z'}}");
    }

    @Test
    void upsertTakesEqualitiesFromTheQuery() {
        final String stored = "{_id: 1}";
        assertUpserts(stored, "{_id: 2, w: {$in: [3]}}", "{$set: {x: 1}}",
                "{_id: 2, w: 3, x: 1}");
        assertUpserts(stored, "{_id: 2, w: {$eq: 3}}", "{$set: {x: 1}}",
                "{_id: 2, w: 3, x: 1}");
        assertUpserts(stored, "{_id: 2, w: {$all: [3]}}", "{$set: {x: 1}}",
                "{_id: 2, w: 3, x: 1}");
        assertUpserts(stored, "{$and: [{_id: 2}, {w: 3}]}", "{$set: {x: 1}}",
                "{_id: 2, w: 3, x: 1}");
        assertUpserts(stored, "{$or: [{_id: 2}]}", "{$set: {x: 1}}",
                "{_id: 2, x: 1}");
        assertUpserts(stored, "{w: 3, _id: 2}", "{$set: {x: 1}}",
                "{_id: 2, w: 3, x: 1}");
        assertUpserts(stored, "{_id: 2, w: {$in: [3, 4]}}", "{$set: {x: 1}}",
                "{_id: 2, x: 1}");
        assertUpserts(stored, "{_id: 2, w: {$gt: 1}}", "{$set: {x: 1}}",
                "{_id: 2, x: 1}");
        assertUpserts(stored, "{_id: 2, 'w.k': 3}", "{$push: {'w.l': 1}}",
                "{_id: 2, w: {k: 3, l: [1]}}");
        assertUpserts(stored, "{_id: 2, w: 3}", "{z: 1, a: 2}",
                "{_id: 2, z: 1, a: 2}");
        assertUpserts(stored, "{w: 3}", "{z: 1, _id: 2}",
                "{_id: 2, z: 1}");
        assertUpserts(stored, "{w: 3}", "{$set: {z: 1, _id: 2}}",
                "{_id: 2, w: 3, z: 1}");
        assertUpserts(stored, "{_id: 2}", "{$setOnInsert: {'a.b': 1}, $bit: {c: {or: 4}}}",
                "{_id: 2, a: {b: 1}, c: 4}");
        assertUpserts(stored, "{_id: 2, a: [1, 2]}", "{$set: {'a.$[i]': 9}}", "[{i: 2}]",
                "{_id: 2, a: [1, 9]}");
        assertUpsertFails(54, stored, "{w: 3, $and: [{w: 3}]}", "{$set: {x: 1}}");
        assertUpsertFails(54, stored, "{w: 3, 'w.k': 1}", "{$set: {x: 1}}");
        assertUpsertFails(66, stored, "{_id: 2}", "{$set: {_id: 3}}");
        assertUpsertFails(2, stored, "{_id: 2, a: 1}", "{$set: {'a.$': 3}}");
        assertUpsertFails(224, stored, "{$expr: {$eq: ['$_id', 1]}}", "{$set: {a: 3}}");
        assertUpsertFails(111, stored, "{'_id.k': 2}", "{z: 1}");
        assertUpsertFails(53, stored, "{w: 3}", "{$set: {_id: [1]}}");
    }

    @Test
    void pullMatchesElementsLikeTheServer() {
        final String stored = "{_id: 1, a: [1, [1, 2], 2, 2.0], m: [{k: 1, j: 1}, {k: 2}, {j: 3}, 5]}";
        assertUpdates(stored, "{}", "{$pull: {a: {$in: [1]}}}",
                "{_id: 1, a: [2, 2.0], m: [{k: 1, j: 1}, {k: 2}, {j: 3}, 5]}");
        assertUpdates(stored, "{}", "{$pull: {a: 1}}",
                "{_id: 1, a: [[1, 2], 2, 2.0], m: [{k: 1, j: 1}, {k: 2}, {j: 3}, 5]}");
        assertUpdates(stored, "{}", "{$pull: {m: {k: null}}}",
                "{_id: 1, a: [1, [1, 2], 2, 2.0], m: [{k: 1, j: 1}, {k: 2}, 5]}");
        assertUpdates(stored, "{}", "{$pull: {m: {}}}",
                "{_id: 1, a: [1, [1, 2], 2, 2.0], m: [5]}");
        assertUpdates(stored, "{}", "{$pull: {m: {$or: [{k: 2}, {j: 3}]}}}",
                "{_id: 1, a: [1, [1, 2], 2, 2.0], m: [{k: 1, j: 1}, 5]}");
        assertUpdates(stored, "{}", "{$pull: {m: {k: 1}}}",
                "{_id: 1, a: [1, [1, 2], 2, 2.0], m: [{k: 2}, {j: 3}, 5]}");
        assertUpdates(stored, "{}", "{$pullAll: {a: [2, [1, 2]]}}",
                "{_id: 1, a: [1], m: [{k: 1, j: 1}, {k: 2}, {j: 3}, 5]}");
        assertFails(2, stored, "{}", "{$pull: {_id: 1}}");
        assertUpdates(stored, "{}", "{$pop: {a: 1}}",
                "{_id: 1, a: [1, [1, 2], 2], m: [{k: 1, j: 1}, {k: 2}, {j: 3}, 5]}");
        assertFails(9, stored, "{}", "{$pop: {a: 2}}");
    }

    private static void assertUpdates(
            final String stored, final String query, final String update, final String expected) {
        assertUpdates(stored, query, update, "[]", expected);
    }

    private static void assertUpdates(
            final String stored,
            final String query,
            final String update,
            final String arrayFilters,
            final String expected) {
        assertResult(stored, query, update, arrayFilters, expected, 1);
    }

    private static void assertUnchanged(final String stored, final String query, final String update) {
        assertUnchanged(stored, query, update, "[]");
    }

    private static void assertUnchanged(
            final String stored, final String query, final String update, final String arrayFilters) {
        assertResult(stored, query, update, arrayFilters, stored, 0);
    }

    private static void assertResult(
            final String stored,
            final String query,
            final String update,
            final String arrayFilters,
            final String expected,
            final int modified) {
        final InMemoryCollectionStore store = storeOf(stored);
        final UpdateManyResult result =
                store.update(Document.parse(query), Document.parse(update), false, false, documents(arrayFilters));
        assertEquals(1, result.matchedCount(), update);
        assertEquals(modified, result.modifiedCount(), update);
        assertEquals(json(Document.parse(expected)), json(store.findAll().get(0)), update);
    }

    private static void assertUpserts(
            final String stored, final String query, final String update, final String expected) {
        assertUpserts(stored, query, update, "[]", expected);
    }

    private static void assertUpserts(
            final String stored,
            final String query,
            final String update,
            final String arrayFilters,
            final String expected) {
        final InMemoryCollectionStore store = storeOf(stored);
        final UpdateManyResult result =
                store.update(Document.parse(query), Document.parse(update), false, true, documents(arrayFilters));
        assertTrue(result.upserted(), update);
        assertEquals(json(Document.parse(expected)), json(store.findAll().get(1)), query);
    }

    private static void assertFails(final int code, final String stored, final String query, final String update) {
        assertFails(code, stored, query, update, "[]");
    }

    private static void assertFails(
            final int code,
            final String stored,
            final String query,
            final String update,
            final String arrayFilters) {
        assertFails(code, stored, query, update, arrayFilters, false);
    }

    private static void assertUpsertFails(
            final int code, final String stored, final String query, final String update) {
        assertFails(code, stored, query, update, "[]", true);
    }

    private static void assertFails(
            final int code,
            final String stored,
            final String query,
            final String update,
            final String arrayFilters,
            final boolean upsert) {
        final InMemoryCollectionStore store = storeOf(stored);
        final UpdateException error = assertThrows(
                UpdateException.class,
                () -> store.update(
                        Document.parse(query), Document.parse(update), false, upsert, documents(arrayFilters)),
                update);
        assertEquals(code, error.code(), update + ": " + error.getMessage());
        assertEquals(1, store.findAll().size());
        assertEquals(json(Document.parse(stored)), json(store.findAll().get(0)), update);
    }

    private static InMemoryCollectionStore storeOf(final String document) {
        final InMemoryCollectionStore store = new InMemoryCollectionStore();
        store.insertMany(List.of(Document.parse(document)));
        return store;
    }

    private static List<Document> documents(final String array) {
        return new ArrayList<>(Document.parse("{v: " + array + "}").getList("v", Document.class));
    }

    private static String json(final Document document) {
        return document.toJson(EXTENDED);
    }
}
