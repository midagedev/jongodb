package org.jongodb.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.bson.BsonDocument;
import org.jongodb.engine.InMemoryEngineStore;
import org.junit.jupiter.api.Test;

class FindAndModifyCommandE2ETest {
    @Test
    void removeModeRejectsUpdateNewAndUpsertOptions() {
        final CommandDispatcher dispatcher = new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));

        final BsonDocument updateWithRemove = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{},\"remove\":true,\"update\":{\"$set\":{\"name\":\"neo\"}}}"));
        assertCommandError(updateWithRemove, "FailedToParse");

        final BsonDocument updateArrayWithRemove = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{},\"remove\":true,\"update\":[{\"$set\":{\"name\":\"neo\"}}]}"));
        assertCommandError(updateArrayWithRemove, "FailedToParse");

        final BsonDocument updateScalarWithRemove = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{},\"remove\":true,\"update\":1}"));
        assertCommandError(updateScalarWithRemove, "FailedToParse");

        final BsonDocument newWithRemove = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{},\"remove\":true,\"new\":true}"));
        assertCommandError(newWithRemove, "FailedToParse");

        final BsonDocument upsertWithRemove = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{},\"remove\":true,\"upsert\":true}"));
        assertCommandError(upsertWithRemove, "FailedToParse");
    }

    @Test
    void sortPicksTheSameDocumentAsFind() {
        final CommandDispatcher dispatcher = new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));
        dispatcher.dispatch(BsonDocument.parse(
                "{\"insert\":\"jobs\",\"$db\":\"app\",\"documents\":[{\"_id\":1,\"rank\":3},{\"_id\":2,\"rank\":[5,1]}]}"));

        final BsonDocument response = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"jobs\",\"$db\":\"app\",\"query\":{},\"sort\":{\"rank\":1},\"remove\":true}"));

        assertEquals(2, response.getDocument("value").getInt32("_id").getValue());
    }

    @Test
    void removeModeDeletesSingleMatchedDocument() {
        final CommandDispatcher dispatcher = new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));

        dispatcher.dispatch(BsonDocument.parse(
                "{\"insert\":\"users\",\"$db\":\"app\",\"documents\":[{\"_id\":1,\"name\":\"alpha\"},{\"_id\":2,\"name\":\"alpha\"}]}"));

        final BsonDocument removeResponse = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{\"name\":\"alpha\"},\"remove\":true}"));

        assertEquals(1.0, removeResponse.get("ok").asNumber().doubleValue());
        assertEquals(1, removeResponse.getDocument("lastErrorObject").getInt32("n").getValue());
        assertFalse(removeResponse.getDocument("lastErrorObject").containsKey("updatedExisting"));
        assertEquals("alpha", removeResponse.get("value").asDocument().getString("name").getValue());

        final BsonDocument countAfter = dispatcher.dispatch(BsonDocument.parse(
                "{\"count\":\"users\",\"$db\":\"app\",\"query\":{\"name\":\"alpha\"}}"));
        assertEquals(1L, countAfter.getInt32("n").getValue());
    }

    @Test
    void removeModeSupportsProjectionAliasAndRejectsProjectionConflicts() {
        final CommandDispatcher dispatcher = new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));
        dispatcher.dispatch(BsonDocument.parse(
                "{\"insert\":\"users\",\"$db\":\"app\",\"documents\":[{\"_id\":1,\"name\":\"alpha\",\"tier\":2}]}"));

        final BsonDocument projectionResponse = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{\"_id\":1},\"remove\":true,\"projection\":{\"name\":1,\"_id\":0}}"));
        assertEquals(1.0, projectionResponse.get("ok").asNumber().doubleValue());
        assertEquals("alpha", projectionResponse.get("value").asDocument().getString("name").getValue());
        assertEquals(false, projectionResponse.get("value").asDocument().containsKey("_id"));

        dispatcher.dispatch(BsonDocument.parse(
                "{\"insert\":\"users\",\"$db\":\"app\",\"documents\":[{\"_id\":2,\"name\":\"beta\",\"tier\":3}]}"));
        final BsonDocument fieldsAliasResponse = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{\"_id\":2},\"remove\":true,\"fields\":{\"tier\":1,\"_id\":0}}"));
        assertEquals(1.0, fieldsAliasResponse.get("ok").asNumber().doubleValue());
        assertEquals(3, fieldsAliasResponse.get("value").asDocument().getInt32("tier").getValue());

        dispatcher.dispatch(BsonDocument.parse(
                "{\"insert\":\"users\",\"$db\":\"app\",\"documents\":[{\"_id\":2,\"name\":\"beta\",\"tier\":3}]}"));
        final BsonDocument conflictingProjection = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{\"_id\":2},\"remove\":true,\"fields\":{\"name\":1},\"projection\":{\"tier\":1}}"));
        assertCommandError(conflictingProjection, "BadValue");

        final BsonDocument projectionTypeMismatch = dispatcher.dispatch(BsonDocument.parse(
                "{\"findAndModify\":\"users\",\"$db\":\"app\",\"query\":{\"_id\":2},\"remove\":true,\"projection\":1}"));
        assertCommandError(projectionTypeMismatch, "TypeMismatch");
    }

    @Test
    void fieldsProjectTheReturnedDocumentInEveryMode() {
        final String[][] removals = {
            {"{a: 1}", "{_id: 1, a: [1, 2, 3]}"},
            {"{a: 0}", "{_id: 1, d: [{x: 1}, {x: 2, y: 3}], o: {k: 1, z: 2}}"},
            {"{_id: 1}", "{_id: 1}"},
            {"{_id: 0, 'o.k': 1}", "{o: {k: 1}}"},
            {"{'d.x': 1}", "{_id: 1, d: [{x: 1}, {x: 2}]}"},
            {"{d: {$elemMatch: {x: 2}}}", "{_id: 1, d: [{x: 2, y: 3}]}"},
            {"{'a.$': 1}", "{_id: 1, a: [2]}"},
            {"{a: {$slice: -1}, d: 0, o: 0}", "{_id: 1, a: [3]}"},
        };
        for (final String[] removal : removals) {
            final CommandDispatcher dispatcher = dispatcherWithDocument();
            final BsonDocument response = dispatcher.dispatch(BsonDocument.parse(
                    "{findAndModify: 'c', $db: 'app', query: {a: 2}, remove: true, fields: " + removal[0] + "}"));
            assertEquals(BsonDocument.parse(removal[1]), response.getDocument("value"), removal[0]);
        }

        final BsonDocument updated = dispatcherWithDocument().dispatch(BsonDocument.parse(
                "{findAndModify: 'c', $db: 'app', query: {a: 2}, update: {$set: {'a.$': 9}}, new: true, fields: {'d.x': 1, a: 1}}"));
        assertEquals(
                BsonDocument.parse("{_id: 1, a: [1, 9, 3], d: [{x: 1}, {x: 2}]}"), updated.getDocument("value"));
    }

    @Test
    void updatePathsUseTheQueryAndArrayFilters() {
        assertUpdated(
                "query: {'d.x': 2}, update: {$inc: {'d.$.y': 1}}",
                "{_id: 1, a: [1, 2, 3], d: [{x: 1}, {x: 2, y: 4}], o: {k: 1, z: 2}}");
        assertUpdated(
                "query: {_id: 1}, update: {$set: {'a.$[i]': 0}}, arrayFilters: [{i: {$gte: 2}}]",
                "{_id: 1, a: [1, 0, 0], d: [{x: 1}, {x: 2, y: 3}], o: {k: 1, z: 2}}");
        assertUpdated(
                "query: {_id: 1}, update: {$bit: {'o.k': {or: 6}}, $unset: {'a.0': 1}}",
                "{_id: 1, a: [null, 2, 3], d: [{x: 1}, {x: 2, y: 3}], o: {k: 7, z: 2}}");
    }

    @Test
    void invalidUpdateFailsEvenWhenNothingMatches() {
        for (final String update : new String[] {
            "{$set: {a: 1, 'a.b': 2}}", "{$set: {'a.$[i]': 1}}", "{$bit: {a: {foo: 1}}}", "{$foo: {a: 1}}"
        }) {
            final BsonDocument response = dispatcherWithDocument().dispatch(BsonDocument.parse(
                    "{findAndModify: 'c', $db: 'app', query: {_id: 9}, update: " + update + "}"));
            assertEquals(0.0, response.get("ok").asNumber().doubleValue(), update);
        }
    }

    @Test
    void positionalProjectionOfTheNewDocumentIsRejectedBeforeWriting() {
        final CommandDispatcher dispatcher = dispatcherWithDocument();
        assertCommandError(
                dispatcher.dispatch(BsonDocument.parse(
                        "{findAndModify: 'c', $db: 'app', query: {a: 2}, update: {$set: {'a.$': 9}}, new: true, fields: {'a.$': 1}}")),
                "BadValue");
        assertEquals(BsonDocument.parse(DOCUMENT), stored(dispatcher));
    }

    private static final String DOCUMENT = "{_id: 1, a: [1, 2, 3], d: [{x: 1}, {x: 2, y: 3}], o: {k: 1, z: 2}}";

    private static CommandDispatcher dispatcherWithDocument() {
        final CommandDispatcher dispatcher = new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));
        dispatcher.dispatch(BsonDocument.parse("{insert: 'c', $db: 'app', documents: [" + DOCUMENT + "]}"));
        return dispatcher;
    }

    private static BsonDocument stored(final CommandDispatcher dispatcher) {
        return dispatcher.dispatch(BsonDocument.parse("{find: 'c', $db: 'app', filter: {}}"))
                .getDocument("cursor").getArray("firstBatch").get(0).asDocument();
    }

    private static void assertUpdated(final String arguments, final String expected) {
        final CommandDispatcher dispatcher = dispatcherWithDocument();
        final BsonDocument response = dispatcher.dispatch(
                BsonDocument.parse("{findAndModify: 'c', $db: 'app', new: true, " + arguments + "}"));
        assertEquals(BsonDocument.parse(expected), response.getDocument("value"), arguments);
        assertEquals(BsonDocument.parse(expected), stored(dispatcher), arguments);
    }

    private static void assertCommandError(final BsonDocument response, final String codeName) {
        assertEquals(0.0, response.get("ok").asNumber().doubleValue());
        assertEquals(codeName, response.getString("codeName").getValue());
    }
}
