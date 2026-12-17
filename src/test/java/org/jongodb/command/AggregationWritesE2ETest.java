package org.jongodb.command;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.stream.Collectors;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.jongodb.engine.InMemoryEngineStore;
import org.junit.jupiter.api.Test;

/** Pipeline updates, command variables, and {@code $merge}/{@code $out}. Expected values were recorded from MongoDB 7.0. */
class AggregationWritesE2ETest {
    private static final JsonWriterSettings SHELL =
            JsonWriterSettings.builder().outputMode(JsonMode.SHELL).build();

    private final CommandDispatcher dispatcher =
            new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));

    @Test
    void pipelineUpdatesMergeNestedDocumentsAndArrays() {
        insert("""
                {_id: 1, a: 1, o: {x: 1}, items: [{q: 1}, {q: 2}]}, {_id: 2, a: 5}""");
        assertResult(
                """
                {update: "c", updates: [{q: {_id: 1}, u: [{$set: {o: {y: "$a"}, "items.seen": true}}, {$unset: "items.q"}]}]}""",
                """
                {"n": 1, "nModified": 1}""");
        assertResult(
                """
                {find: "c", sort: {_id: 1}}""",
                """
                {"_id": 1, "a": 1, "o": {"x": 1, "y": 1}, "items": [{"seen": true}, {"seen": true}]}
                {"_id": 2, "a": 5}""");
        assertResult(
                """
                {findAndModify: "c", query: {_id: 2}, update: [{$set: {"o.deep.er": {$add: ["$a", 1]}}}], new: true}""",
                """
                {"value": {"_id": 2, "a": 5, "o": {"deep": {"er": 6}}}}""");
        assertResult(
                """
                {findAndModify: "c", query: {_id: 2}, update: [{$project: {o: {deep: 1}}}], new: true}""",
                """
                {"value": {"_id": 2, "o": {"deep": {"er": 6}}}}""");
    }

    @Test
    void pipelineUpdatesReportModifiedDocuments() {
        insert("""
                {_id: 1, a: 1, o: {x: 1}, items: [{q: 1}, {q: 2}]}, {_id: 2, a: 5}""");
        assertResult(
                """
                {update: "c", updates: [{q: {}, u: [{$set: {a: 1}}], multi: true}]}""",
                """
                {"n": 2, "nModified": 1}""");
        assertResult(
                """
                {update: "c", updates: [{q: {_id: 1}, u: []}]}""",
                """
                {"n": 1, "nModified": 0}""");
        assertResult(
                """
                {update: "c", updates: [{q: {_id: 1}, u: [{$replaceWith: {a: 1}}]}]}""",
                """
                {"n": 1, "nModified": 1}""");
        assertResult(
                """
                {update: "c", updates: [{q: {_id: 1}, u: [{$unset: "_id"}]}]}""",
                """
                {"n": 1, "nModified": 1}""");
        assertResult(
                """
                {find: "c", sort: {_id: 1}}""",
                """
                {"_id": 1, "a": 1}
                {"_id": 2, "a": 1}""");
    }

    @Test
    void updateStatementConstantsAreVariables() {
        insert("""
                {_id: 1, a: 1, o: {x: 1}, items: [{q: 1}, {q: 2}]}, {_id: 2, a: 5}""");
        assertResult(
                """
                {update: "c", updates: [{q: {_id: 1}, u: [{$set: {a: {$add: ["$a", "$$step"]}}}], c: {step: 10}}]}""",
                """
                {"n": 1, "nModified": 1}""");
        assertResult(
                """
                {find: "c", sort: {_id: 1}}""",
                """
                {"_id": 1, "a": 11, "o": {"x": 1}, "items": [{"q": 1}, {"q": 2}]}
                {"_id": 2, "a": 5}""");
    }

    @Test
    void letVariablesWorkInEveryCommand() {
        insert("""
                {_id: 1, a: 1, o: {x: 1}, items: [{q: 1}, {q: 2}]}, {_id: 2, a: 5}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {$expr: {$eq: ["$a", "$$v"]}}}, {$project: {w: "$$v"}}], cursor: {}, let: {v: {$add: [2, 3]}}}""",
                """
                {"_id": 2, "w": 5}""");
        assertResult(
                """
                {find: "c", filter: {$expr: {$gt: ["$a", "$$v"]}}, let: {v: 1}}""",
                """
                {"_id": 2, "a": 5}""");
        assertResult(
                """
                {update: "c", updates: [{q: {$expr: {$eq: ["$a", "$$v"]}}, u: [{$set: {hit: "$$v"}}]}], let: {v: 5}}""",
                """
                {"n": 1, "nModified": 1}""");
        assertResult(
                """
                {findAndModify: "c", query: {$expr: {$eq: ["$a", "$$v"]}}, update: [{$set: {fam: "$$v"}}], new: true, let: {v: 5}}""",
                """
                {"value": {"_id": 2, "a": 5, "hit": 5, "fam": 5}}""");
        assertResult(
                """
                {delete: "c", deletes: [{q: {$expr: {$lt: ["$a", "$$v"]}}, limit: 0}], let: {v: 5}}""",
                """
                {"n": 1}""");
        assertResult(
                """
                {find: "c", sort: {_id: 1}}""",
                """
                {"_id": 2, "a": 5, "hit": 5, "fam": 5}""");
    }

    @Test
    void letReachesLookupPipelines() {
        insert("""
                {_id: 1, a: 1, o: {x: 1}, items: [{q: 1}, {q: 2}]}, {_id: 2, a: 5}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: 2}}, {$lookup: {from: "c", pipeline: [{$match: {$expr: {$eq: ["$a", "$$v"]}}}, {$project: {a: 1}}], as: "j"}}], cursor: {}, let: {v: 1}}""",
                """
                {"_id": 2, "a": 5, "j": [{"_id": 1, "a": 1}]}""");
    }

    @Test
    void countAndDistinctRejectLet() {
        insert("""
                {_id: 1, a: 1, o: {x: 1}, items: [{q: 1}, {q: 2}]}, {_id: 2, a: 5}""");
        assertResult(
                """
                {count: "c", query: {}, let: {v: 1}}""",
                """
                error 40415""");
        assertResult(
                """
                {distinct: "c", key: "a", let: {v: 1}}""",
                """
                error 40415""");
    }

    @Test
    void mergeAppliesWhenMatchedModes() {
        insert("""
                {_id: 1, n: 10}, {_id: 3, n: 30}""");
        run("""
                {insert: "t", documents: [{_id: 1, n: 1, old: true}, {_id: 2, n: 2, old: true}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$merge: "t"}], cursor: {}}""",
                "");
        assertResult(
                """
                {find: "t", sort: {_id: 1}}""",
                """
                {"_id": 1, "n": 10, "old": true}
                {"_id": 2, "n": 2, "old": true}
                {"_id": 3, "n": 30}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$merge: {into: "t", whenMatched: "replace", whenNotMatched: "discard"}}], cursor: {}}""",
                "");
        assertResult(
                """
                {find: "t", sort: {_id: 1}}""",
                """
                {"_id": 1, "n": 10}
                {"_id": 2, "n": 2, "old": true}
                {"_id": 3, "n": 30}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$set: {n: 0}}, {$merge: {into: "t", whenMatched: "keepExisting"}}], cursor: {}}""",
                "");
        assertResult(
                """
                {find: "t", sort: {_id: 1}}""",
                """
                {"_id": 1, "n": 10}
                {"_id": 2, "n": 2, "old": true}
                {"_id": 3, "n": 30}""");
    }

    @Test
    void mergeRunsPipelinesWithTheNewDocument() {
        insert("""
                {_id: 1, n: 10}, {_id: 3, n: 30}""");
        run("""
                {insert: "t", documents: [{_id: 1, n: 1, old: true}, {_id: 2, n: 2, old: true}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$merge: {into: "t", whenMatched: [{$set: {n: {$add: ["$n", "$$new.n"]}}}], whenNotMatched: "insert"}}], cursor: {}}""",
                "");
        assertResult(
                """
                {find: "t", sort: {_id: 1}}""",
                """
                {"_id": 1, "n": 11, "old": true}
                {"_id": 2, "n": 2, "old": true}
                {"_id": 3, "n": 30}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$merge: {into: "t", let: {f: "$n"}, whenMatched: [{$set: {f: "$$f"}}]}}], cursor: {}}""",
                "");
        assertResult(
                """
                {find: "t", sort: {_id: 1}}""",
                """
                {"_id": 1, "n": 11, "old": true, "f": 10}
                {"_id": 2, "n": 2, "old": true}
                {"_id": 3, "n": 30, "f": 30}""");
    }

    @Test
    void mergeMatchesOnUniqueIndexFields() {
        insert("""
                {_id: 7, k: "x", n: 10}, {_id: 8, k: "y", n: 20}""");
        run("""
                {createIndexes: "t", indexes: [{key: {k: 1}, name: "k_1", unique: true}]}""");
        run("""
                {insert: "t", documents: [{_id: 1, k: "x", n: 1}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$merge: {into: "t", on: "k"}}], cursor: {}}""",
                """
                error 66""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$project: {_id: 0}}, {$merge: {into: "t", on: "k"}}], cursor: {}}""",
                "");
        assertResult(
                """
                {find: "t", projection: {_id: 0}, sort: {n: 1}}""",
                """
                {"k": "x", "n": 10}
                {"k": "y", "n": 20}""");
    }

    @Test
    void mergeFailsOnMatchedOrUnmatchedDocuments() {
        insert("""
                {_id: 1, n: 10}""");
        run("""
                {insert: "t", documents: [{_id: 1, n: 1, old: true}, {_id: 2, n: 2, old: true}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$merge: {into: "t", whenMatched: "fail"}}], cursor: {}}""",
                """
                error 11000""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$set: {_id: 9}}, {$merge: {into: "t", whenNotMatched: "fail"}}], cursor: {}}""",
                """
                error 13113""");
        assertResult(
                """
                {find: "t", sort: {_id: 1}}""",
                """
                {"_id": 1, "n": 1, "old": true}
                {"_id": 2, "n": 2, "old": true}""");
    }

    @Test
    void outWritesToAnotherDatabase() {
        insert("""
                {_id: 1, n: 10}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$out: {db: "cmd_agg_t", coll: "t"}}], cursor: {}}""",
                "");
        assertResult(
                """
                {find: "t", sort: {_id: 1}}""",
                """
                {"_id": 1, "n": 10}""");
    }

    private void insert(final String documents) {
        run("{insert: \"c\", documents: [" + documents + "]}");
    }

    private BsonDocument run(final String command) {
        return dispatcher.dispatch(BsonDocument.parse(command).append("$db", new BsonString("cmd_agg_t")));
    }

    /** One line per returned document, so field order and number types count. */
    private void assertResult(final String command, final String expected) {
        assertEquals(expected, render(run(command)), command);
    }

    /** The server has a separate code for most invalid arguments; here they all are {@code BadValue}. */
    private static String render(final BsonDocument response) {
        if (response.get("ok").asNumber().intValue() == 0) {
            final int code = response.getInt32("code").getValue();
            return code == 2 ? "rejected" : "error " + code;
        }
        if (response.containsKey("cursor")) {
            return response.getDocument("cursor").getArray("firstBatch").stream()
                    .map(document -> document.asDocument().toJson(SHELL))
                    .collect(Collectors.joining("\n"));
        }
        final BsonDocument counts = new BsonDocument();
        for (final String field : List.of("n", "nModified", "value")) {
            if (response.containsKey(field)) {
                counts.put(field, response.get(field));
            }
        }
        return counts.toJson(SHELL);
    }
}
