package org.jongodb.command;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.jongodb.engine.InMemoryEngineStore;
import org.junit.jupiter.api.Test;

/** Update paths through the command layer; the engine cases are in {@code UpdatePathTest}. */
class UpdatePathCommandE2ETest {
    private static final String TRANSACTION = ", lsid: {id: 'session-1'}, txnNumber: 1, autocommit: false";

    private final CommandDispatcher dispatcher =
            new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));

    @Test
    void updateManyResolvesTheMatchedElementForEachDocument() {
        insert("{_id: 1, a: [1, 2]}, {_id: 2, a: [2, 3]}, {_id: 3, a: [5]}");

        final BsonDocument response =
                run("{update: 'c', $db: 'app', updates: [{q: {a: 2}, u: {$set: {'a.$': 9}}, multi: true}]}");

        assertEquals(2, response.getInt32("nModified").getValue());
        assertStored("{_id: 1, a: [1, 9]}", "{_id: 2, a: [9, 3]}", "{_id: 3, a: [5]}");
    }

    @Test
    void laterStatementsSeeTheElementsWrittenByEarlierOnes() {
        insert("{_id: 1, d: [{x: 1, y: [4]}, {x: 2, y: [5, 6]}]}");

        run("{update: 'c', $db: 'app', updates: ["
                + "{q: {'d.x': 2}, u: {$inc: {'d.$.x': 10}}},"
                + "{q: {'d.x': 12}, u: {$push: {'d.$.y': 0}}},"
                + "{q: {}, u: {$unset: {'d.$[i].y.$[j]': 1}}, arrayFilters: [{'i.x': 12}, {j: 5}]},"
                + "{q: {_id: 2, t: {$in: ['k']}}, u: {$bit: {b: {or: 5}}}, upsert: true}]}");

        assertStored("{_id: 1, d: [{x: 1, y: [4]}, {x: 12, y: [null, 6, 0]}]}", "{_id: 2, t: 'k', b: 5}");
    }

    @Test
    void bulkWriteResolvesPositionalAndFilteredPaths() {
        insert("{_id: 1, a: [1, 2, 3]}, {_id: 2, a: [3]}");

        run("{bulkWrite: 'c', $db: 'app', operations: ["
                + "{updateOne: {filter: {a: 2}, update: {$set: {'a.$': 7}}}},"
                + "{updateMany: {filter: {}, update: {$inc: {'a.$[i]': 1}}, arrayFilters: [{i: {$gte: 3}}]}},"
                + "{updateOne: {filter: {_id: 2}, update: {$set: {'a.2': 0}}}}]}");

        assertStored("{_id: 1, a: [1, 8, 4]}", "{_id: 2, a: [4, null, 0]}");
    }

    @Test
    void emptyReplacementKeepsOnlyTheId() {
        insert("{_id: 1, a: 1}, {_id: 2, a: 1}");

        run("{update: 'c', $db: 'app', updates: [{q: {_id: 1}, u: {}}]}");
        run("{replaceOne: 'c', $db: 'app', filter: {_id: 2}, replacement: {}}");

        assertStored("{_id: 1}", "{_id: 2}");
    }

    @Test
    void transactionsCommitPositionalUpdates() {
        insert("{_id: 1, a: [1, 2, 3]}");

        run("{update: 'c', $db: 'app', updates: [{q: {a: 2}, u: {$set: {'a.$': 9}}}], startTransaction: true"
                + TRANSACTION + "}");
        run("{findAndModify: 'c', $db: 'app', query: {a: 9}, update: {$push: {b: 1}, $mul: {'a.$': 2}}"
                + TRANSACTION + "}");
        assertStored("{_id: 1, a: [1, 2, 3]}");
        run("{commitTransaction: 1, $db: 'app'" + TRANSACTION + "}");

        assertStored("{_id: 1, a: [1, 18, 3], b: [1]}");
    }

    private void insert(final String documents) {
        run("{insert: 'c', $db: 'app', documents: [" + documents + "]}");
    }

    private BsonDocument run(final String command) {
        final BsonDocument response = dispatcher.dispatch(BsonDocument.parse(command));
        assertEquals(1.0, response.get("ok").asNumber().doubleValue(), response.toJson());
        assertEquals(false, response.containsKey("writeErrors"), response.toJson());
        return response;
    }

    private void assertStored(final String... expected) {
        final List<String> stored = run("{find: 'c', $db: 'app', filter: {}}")
                .getDocument("cursor").getArray("firstBatch").stream()
                .map(BsonValue::asDocument).map(BsonDocument::toJson).toList();
        assertEquals(List.of(expected).stream().map(BsonDocument::parse).map(BsonDocument::toJson).toList(), stored);
    }
}
