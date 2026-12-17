package org.jongodb.command;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.jongodb.engine.InMemoryEngineStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Expected codes and documents were recorded from MongoDB 7.0. */
class CommandSyntaxTest {
    private final CommandDispatcher dispatcher =
            new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "{insert: 'c', documents: [{_id: 9}], bogus: 1} | 40415",
        "{update: 'c', updates: [{q: {}, u: {$set: {a: 1}}, bogus: 1}]} | 40415",
        "{delete: 'c', deletes: [{q: {}, limit: 1, bogus: 1}]} | 40415",
        "{aggregate: 'c', pipeline: [], cursor: {}, bogus: 1} | 40415",
        "{count: 'c', bogus: 1} | 40415",
        "{delete: 'c', deletes: [{q: {}}]} | 40414",
        "{distinct: 'c'} | 40414",
        "{find: 'c', collation: {strength: 2}} | 40414",
        "{find: 'c', collation: {locale: 'ko_KR'}} | 2",
        "{find: 'c', collation: {locale: 'en', bogus: 1}} | 40415",
        "{find: 'c', maxTimeMS: -1} | 2",
        "{find: ''} | 73",
        "{find: 'a$b'} | 73",
        "{insert: 'system.foo', documents: [{_id: 1}]} | 73",
        "{count: 'c', skip: -1} | 51024",
        "{renameCollection: 'app.c', to: 'app.d'} | 13",
        "{createIndexes: 'c', indexes: [{key: {}, name: 'x'}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 0}, name: 'x'}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 'bad'}, name: 'x'}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 1}, name: ''}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 1}}]} | 9",
        "{createIndexes: 'c', indexes: [{key: {n: 1}, name: 'x', bogus: 1}]} | 197",
        "{createIndexes: 'c', indexes: [{key: {a: 1, b: 1}, name: 'x', expireAfterSeconds: 1}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 1}, name: 'x', expireAfterSeconds: -1}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 1}, name: 'x', sparse: true, partialFilterExpression: {n: 1}}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 1}, name: 'x', partialFilterExpression: {n: {$ne: 1}}}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 1}, name: 'x', partialFilterExpression: {$nor: [{n: 1}]}}]} | 67",
        "{createIndexes: 'c', indexes: [{key: {n: 'hashed'}, name: 'x', unique: true}]} | 16764",
    })
    void malformedCommandsFailWithTheServerCode(final String command, final int code) {
        final BsonDocument response = run(command);
        assertEquals(0.0, response.getNumber("ok").doubleValue(), response::toJson);
        assertEquals(code, response.getInt32("code").getValue(), response::toJson);
    }

    @Test
    void genericFieldsAndDriverMetadataAreAccepted() {
        assertOk("{insert: 'c', documents: [{_id: 1}], comment: 'x', maxTimeMS: 10, $readPreference: {mode: 'primary'},"
                + " apiVersion: '1', writeConcern: {w: 1}}");
        assertOk("{count: 'c', query: {}, limit: -1, readConcern: {level: 'local'}}");
        assertOk("{listCollections: 1, filter: {name: {$regex: '^c'}}, nameOnly: true}");
        assertEquals(1, firstBatch("{listCollections: 1, filter: {name: {$regex: '^c'}}}").size());
    }

    @Test
    void listIndexesKeepsTheOptionsThatOnlyDescribeTheIndex() {
        assertOk("{createIndexes: 'c', indexes: ["
                + "{key: {a: 'text', b: 'text'}, name: 'text', weights: {a: 5}},"
                + "{key: {g: '2dsphere'}, name: 'geo'},"
                + "{key: {h: 1}, name: 'hidden', hidden: true, sparse: false, partialFilterExpression: {h: {$gt: 1}}},"
                + "{key: {_id: 1}, name: 'other name'}]}");
        assertEquals(
                List.of(
                        BsonDocument.parse("{v: 2, key: {_id: 1}, name: '_id_'}"),
                        BsonDocument.parse("{v: 2, key: {_fts: 'text', _ftsx: 1}, name: 'text', weights: {a: 5, b: 1},"
                                + " default_language: 'english', language_override: 'language', textIndexVersion: 3}"),
                        BsonDocument.parse("{v: 2, key: {g: '2dsphere'}, name: 'geo', '2dsphereIndexVersion': 3}"),
                        BsonDocument.parse("{v: 2, key: {h: 1}, name: 'hidden',"
                                + " partialFilterExpression: {h: {$gt: 1}}, hidden: true}")),
                firstBatch("{listIndexes: 'c'}"));
    }

    @Test
    void compoundIndexesRejectParallelArrays() {
        assertOk("{createIndexes: 'c', indexes: [{key: {a: 1, b: 1}, name: 'x'}, {key: {'i.p': 1, 'i.q': 1}, name: 'y'}]}");

        assertEquals(171, writeErrorCode("{insert: 'c', documents: [{_id: 1, a: [1], b: [2]}]}"));
        assertEquals(171, writeErrorCode("{insert: 'c', documents: [{_id: 1, i: [{p: [1], q: [2]}]}]}"));
        assertOk("{insert: 'c', documents: [{_id: 1, a: [1, 2], b: 3, i: [{p: 1, q: 2}, {p: 3}]}]}");
        assertEquals(171, writeErrorCode("{update: 'c', updates: [{q: {_id: 1}, u: {$set: {b: [1]}}}]}"));
    }

    @Test
    void insertStoresIdFirst() {
        assertOk("{insert: 'c', documents: [{n: 1, _id: 7}]}");
        assertEquals(List.of("_id", "n"), List.copyOf(firstBatch("{find: 'c'}").get(0).asDocument().keySet()));
    }

    private int writeErrorCode(final String command) {
        return run(command).getArray("writeErrors").get(0).asDocument().getInt32("code").getValue();
    }

    private void assertOk(final String command) {
        final BsonDocument response = run(command);
        assertEquals(1.0, response.getNumber("ok").doubleValue(), response::toJson);
        assertEquals(false, response.containsKey("writeErrors"), response::toJson);
    }

    private List<BsonValue> firstBatch(final String command) {
        return run(command).getDocument("cursor").getArray("firstBatch").getValues();
    }

    private BsonDocument run(final String command) {
        return dispatcher.dispatch(BsonDocument.parse(command).append("$db", new org.bson.BsonString("app")));
    }
}
