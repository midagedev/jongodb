package org.jongodb.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.List;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.jongodb.engine.InMemoryEngineStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Responses were compared with mongod 7.0. */
class CollectionValidatorCommandE2ETest {
    private CommandDispatcher dispatcher;

    @BeforeEach
    void createValidatedCollection() {
        dispatcher = new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));
        assertOk(run("{create: 'c', validator: {n: {$gt: 0}}}"));
    }

    @Test
    void orderedInsertStopsAtTheRejectedDocument() {
        final BsonDocument response = run("{insert: 'c', documents: [{_id: 1, n: 1}, {_id: 2, n: -1}, {_id: 3, n: 3}]}");
        assertEquals(
                BsonDocument.parse("{n: 1, writeErrors: [{index: 1, code: 121, errmsg: 'Document failed validation',"
                        + " errInfo: {failingDocumentId: 2, details: {operatorName: '$gt', specifiedAs: {n: {$gt: 0}}}}}],"
                        + " ok: 1.0}"),
                response);
        assertContents("[{_id: 1, n: 1}]");
    }

    @Test
    void unorderedInsertReportsValidationBeforeDuplicateKeys() {
        insert("{_id: 1, n: 1}");
        final BsonDocument response = run("{insert: 'c', ordered: false, documents:"
                + " [{_id: 1, n: -1}, {_id: 1, n: 1}, {_id: 2, n: 2}, {_id: 3, n: -3}]}");
        assertEquals(1, response.getInt32("n").getValue());
        assertEquals(List.of(121, 11000, 121), writeErrorCodes(response));
        assertContents("[{_id: 1, n: 1}, {_id: 2, n: 2}]");
    }

    @Test
    void everyUpdateFormIsChecked() {
        insert("{_id: 1, n: 1}");
        for (final String update : List.of(
                "{q: {_id: 1}, u: {$set: {n: -1}}}",
                "{q: {_id: 1}, u: {n: -1}}",
                "{q: {_id: 1}, u: [{$set: {n: -1}}]}",
                "{q: {_id: 1}, u: {$unset: {n: 1}}}",
                "{q: {}, u: {$inc: {n: -5}}, multi: true}",
                "{q: {_id: 9}, u: {$set: {n: -1}}, upsert: true}",
                "{q: {_id: 9}, u: {n: -1}, upsert: true}",
                "{q: {_id: 9}, u: [{$set: {n: -1}}], upsert: true}")) {
            final BsonDocument response = run("{update: 'c', updates: [" + update + "]}");
            assertEquals(List.of(121), writeErrorCodes(response), update);
            assertEquals(0, response.getInt32("n").getValue(), update);
            assertEquals(0, response.getInt32("nModified").getValue(), update);
        }
        assertContents("[{_id: 1, n: 1}]");
    }

    @Test
    void updateBatchHonoursOrderedAndReportsIndexes() {
        insert("{_id: 1, n: 1}");
        final String updates = "updates: [{q: {_id: 1}, u: {$set: {z: 1}}}, {q: {_id: 1}, u: {$set: {n: -1}}},"
                + " {q: {_id: 2}, u: {$set: {n: 2}}, upsert: true}]";

        final BsonDocument ordered = run("{update: 'c', " + updates + "}");
        assertEquals(1, ordered.getInt32("n").getValue());
        assertEquals(1, ordered.getArray("writeErrors").get(0).asDocument().getInt32("index").getValue());
        assertContents("[{_id: 1, n: 1, z: 1}]");

        final BsonDocument unordered = run("{update: 'c', ordered: false, " + updates + "}");
        assertEquals(2, unordered.getInt32("n").getValue());
        assertEquals(BsonDocument.parse("{v: [{index: 2, _id: 2}]}").getArray("v"), unordered.getArray("upserted"));
        assertContents("[{_id: 1, n: 1, z: 1}, {_id: 2, n: 2}]");
    }

    @Test
    void findAndModifyFailsTheCommand() {
        insert("{_id: 1, n: 1}");
        for (final String command : List.of(
                "{findAndModify: 'c', query: {_id: 1}, update: {$set: {n: -1}}}",
                "{findAndModify: 'c', query: {_id: 1}, update: {n: -1}}",
                "{findAndModify: 'c', query: {_id: 1}, update: [{$set: {n: -1}}]}",
                "{findAndModify: 'c', query: {_id: 9}, update: {$set: {n: -1}}, upsert: true}",
                "{findOneAndUpdate: 'c', filter: {_id: 1}, update: {$set: {n: -1}}}",
                "{findOneAndReplace: 'c', filter: {_id: 1}, replacement: {n: -1}}")) {
            final BsonDocument response = run(command);
            assertError(response, 121, "DocumentValidationFailure");
            assertEquals(
                    "Plan executor error during findAndModify :: caused by :: Document failed validation",
                    response.getString("errmsg").getValue());
            assertEquals("$gt", response.getDocument("errInfo").getDocument("details").getString("operatorName").getValue());
        }
        assertContents("[{_id: 1, n: 1}]");
    }

    @Test
    void bulkWriteStopsAtTheRejectedOperation() {
        final String operations = "operations: [{insertOne: {document: {_id: 1, n: 1}}},"
                + " {replaceOne: {filter: {_id: 1}, replacement: {n: -1}}}, {insertOne: {document: {_id: 2, n: 2}}}]";
        final BsonDocument rejected = run("{bulkWrite: 'c', " + operations + "}");
        assertEquals(List.of(121), writeErrorCodes(rejected));
        assertEquals(
                1,
                rejected.getArray("writeErrors").get(0).asDocument().getDocument("errInfo").getInt32("failingDocumentId").getValue());
        assertContents("[{_id: 1, n: 1}]");

        run("{delete: 'c', deletes: [{q: {}, limit: 0}]}");
        assertFalse(run("{bulkWrite: 'c', bypassDocumentValidation: true, " + operations + "}").containsKey("writeErrors"));
        assertEquals(2, contents().size());
    }

    @Test
    void bypassDocumentValidationSkipsTheCheck() {
        assertFalse(run("{insert: 'c', documents: [{_id: 1, n: -1}], bypassDocumentValidation: true}").containsKey("writeErrors"));
        assertFalse(run("{update: 'c', updates: [{q: {_id: 1}, u: {$set: {z: 1}}}], bypassDocumentValidation: 1}")
                .containsKey("writeErrors"));
        assertOk(run("{findAndModify: 'c', query: {_id: 1}, update: {$set: {z: 2}}, bypassDocumentValidation: true}"));
        assertContents("[{_id: 1, n: -1, z: 2}]");

        assertEquals(
                List.of(121),
                writeErrorCodes(run("{insert: 'c', documents: [{_id: 2, n: -1}], bypassDocumentValidation: false}")));
        assertError(run("{insert: 'c', documents: [{_id: 2}], bypassDocumentValidation: 'x'}"), 14, "TypeMismatch");
    }

    @Test
    void moderateAllowsUpdatesOfDocumentsThatAlreadyViolate() {
        run("{insert: 'c', documents: [{_id: 1, n: -1}, {_id: 2, n: 1}], bypassDocumentValidation: true}");
        assertEquals(List.of(121), writeErrorCodes(run("{update: 'c', updates: [{q: {_id: 1}, u: {$set: {z: 1}}}]}")));
        assertFalse(run("{update: 'c', updates: [{q: {_id: 1}, u: {$set: {n: -1}}}]}").containsKey("writeErrors"));

        assertOk(run("{collMod: 'c', validationLevel: 'moderate'}"));
        assertFalse(run("{update: 'c', updates: [{q: {_id: 1}, u: {$set: {z: 1}}}]}").containsKey("writeErrors"));
        assertOk(run("{findAndModify: 'c', query: {_id: 1}, update: {$set: {z: 2}}}"));
        assertEquals(List.of(121), writeErrorCodes(run("{update: 'c', updates: [{q: {_id: 2}, u: {$set: {n: -1}}}]}")));
        assertEquals(List.of(121), writeErrorCodes(run("{insert: 'c', documents: [{_id: 3, n: -1}]}")));
        assertEquals(
                List.of(121),
                writeErrorCodes(run("{update: 'c', updates: [{q: {_id: 3}, u: {$set: {n: -1}}, upsert: true}]}")));
        assertContents("[{_id: 1, n: -1, z: 2}, {_id: 2, n: 1}]");
    }

    @Test
    void warnAndOffLetWritesThrough() {
        assertOk(run("{collMod: 'c', validationAction: 'warn'}"));
        insert("{_id: 1, n: -1}");
        assertOk(run("{collMod: 'c', validationAction: 'error', validationLevel: 'off'}"));
        insert("{_id: 2, n: -1}");
        assertOk(run("{collMod: 'c', validationLevel: 'strict'}"));
        assertEquals(List.of(121), writeErrorCodes(run("{insert: 'c', documents: [{_id: 3, n: -1}]}")));
        assertOk(run("{collMod: 'c', validator: {}}"));
        insert("{_id: 3, n: -1}");
    }

    @Test
    void listCollectionsReportsOptionsAsGiven() {
        assertEquals(BsonDocument.parse("{validator: {n: {$gt: 0}}}"), options("c"));
        assertOk(run("{collMod: 'c', validationLevel: 'moderate'}"));
        assertEquals(
                BsonDocument.parse("{validator: {n: {$gt: 0}}, validationLevel: 'moderate', validationAction: 'error'}"),
                options("c"));
        assertOk(run("{collMod: 'c', validator: {}}"));
        assertEquals(BsonDocument.parse("{validationLevel: 'moderate', validationAction: 'error'}"), options("c"));

        assertOk(run("{create: 'empty', validator: {}}"));
        assertOk(run("{create: 'warned', validationAction: 'warn'}"));
        assertOk(run("{collMod: 'empty'}"));
        assertEquals(new BsonDocument(), options("empty"));
        assertEquals(BsonDocument.parse("{validationAction: 'warn'}"), options("warned"));
    }

    @Test
    void invalidOptionsAreRejectedWithServerCodes() {
        assertError(run("{create: 'x', validator: 1}"), 14, "TypeMismatch");
        assertError(run("{create: 'x', validationLevel: 1}"), 14, "TypeMismatch");
        assertError(run("{create: 'x', validationLevel: 'loose'}"), 2, "BadValue");
        assertError(run("{create: 'x', validationAction: 'log'}"), 2, "BadValue");
        assertError(run("{create: 'x', validator: {$nope: 1}}"), 2, "BadValue");
        assertError(run("{create: 'x', validator: {a: {$nope: 1}}}"), 2, "BadValue");
        assertError(run("{create: 'x', validator: {$where: '1'}}"), 2, "BadValue");
        assertError(run("{create: 'x', validator: {a: {$in: 1}}}"), 2, "BadValue");
        assertError(run("{create: 'x', validator: {$jsonSchema: {nope: 1}}}"), 9, "FailedToParse");
        assertError(run("{create: 'x', validator: {$expr: {$gt: ['$$v', 1]}}}"), 17276, "Location17276");
        assertError(run("{create: 'x', validator: {a: {$near: [0, 0]}}}"), 238, "NotImplemented");
        assertError(dispatch("{create: 'x', $db: 'admin', validator: {a: 1}}"), 72, "InvalidOptions");
        assertError(run("{create: 'c', validator: {$nope: 1}}"), 48, "NamespaceExists");

        final BsonDocument collMod = run("{collMod: 'c', validator: {$jsonSchema: {nope: 1}}, validationLevel: 'off'}");
        assertError(collMod, 9, "FailedToParse");
        assertEquals(
                "Parsing of collection validator failed :: caused by :: Unknown $jsonSchema keyword: nope",
                collMod.getString("errmsg").getValue());
        assertError(run("{collMod: 'c', validator: {a: {$near: [0, 0]}}}"), 238, "NotImplemented");
        assertEquals(BsonDocument.parse("{validator: {n: {$gt: 0}}}"), options("c"));
        assertEquals(1, run("{listCollections: 1}").getDocument("cursor").getArray("firstBatch").size());
    }

    @Test
    void jsonSchemaFailureNamesTheProperties() {
        assertOk(run("{create: 'users', validator: {$jsonSchema: {bsonType: 'object', required: ['name'],"
                + " properties: {age: {bsonType: 'int', minimum: 0}}}}}"));
        final BsonDocument response = run("{insert: 'users', documents: [{_id: 1, age: -1}]}");
        assertEquals(
                BsonDocument.parse("{failingDocumentId: 1, details: {operatorName: '$jsonSchema', schemaRulesNotSatisfied: ["
                        + "{operatorName: 'properties', propertiesNotSatisfied: [{propertyName: 'age', details: ["
                        + "{operatorName: 'minimum', specifiedAs: {minimum: 0}}]}]},"
                        + "{operatorName: 'required', specifiedAs: {required: ['name']}, missingProperties: ['name']}]}}"),
                response.getArray("writeErrors").get(0).asDocument().getDocument("errInfo"));
    }

    @Test
    void outLeavesTheTargetUntouchedAndMergeWritesTheAcceptedDocuments() {
        insert("{_id: 9, n: 9}");
        run("{insert: 'src', documents: [{_id: 9, k: 1}, {_id: 1, n: -1}, {_id: 2, n: 2}]}");

        assertError(run("{aggregate: 'src', pipeline: [{$out: 'c'}], cursor: {}}"), 121, "DocumentValidationFailure");
        assertContents("[{_id: 9, n: 9}]");

        assertError(run("{aggregate: 'src', pipeline: [{$merge: 'c'}], cursor: {}}"), 121, "DocumentValidationFailure");
        assertContents("[{_id: 9, n: 9, k: 1}, {_id: 2, n: 2}]");

        assertOk(run("{aggregate: 'src', pipeline: [{$out: 'c'}], cursor: {}, bypassDocumentValidation: true}"));
        assertContents("[{_id: 9, k: 1}, {_id: 1, n: -1}, {_id: 2, n: 2}]");
        assertEquals(BsonDocument.parse("{validator: {n: {$gt: 0}}}"), options("c"));
    }

    @Test
    void mergeChecksOnlyTheDocumentsItWrites() {
        run("{insert: 'c', documents: [{_id: 1, n: -1}], bypassDocumentValidation: true}");
        run("{insert: 'src', documents: [{_id: 2, n: 2}]}");
        assertOk(run("{aggregate: 'src', pipeline: [{$merge: 'c'}], cursor: {}}"));
        assertContents("[{_id: 1, n: -1}, {_id: 2, n: 2}]");

        run("{insert: 'src', documents: [{_id: 1, z: 1}]}");
        final String merge = "{aggregate: 'src', pipeline: [{$merge: 'c'}], cursor: {}}";
        assertError(run(merge), 121, "DocumentValidationFailure");
        assertOk(run("{collMod: 'c', validationLevel: 'moderate'}"));
        assertOk(run(merge));
        assertContents("[{_id: 1, n: -1, z: 1}, {_id: 2, n: 2}]");
    }

    private void insert(final String document) {
        final BsonDocument response = run("{insert: 'c', documents: [" + document + "]}");
        assertOk(response);
        assertFalse(response.containsKey("writeErrors"), response::toJson);
    }

    private BsonDocument run(final String command) {
        return dispatch(command.substring(0, command.length() - 1) + ", $db: 'app'}");
    }

    private BsonDocument dispatch(final String command) {
        return dispatcher.dispatch(BsonDocument.parse(command));
    }

    private BsonDocument options(final String collection) {
        return run("{listCollections: 1, filter: {name: '" + collection + "'}}")
                .getDocument("cursor").getArray("firstBatch").get(0).asDocument().getDocument("options");
    }

    private List<BsonValue> contents() {
        return run("{find: 'c', filter: {}}").getDocument("cursor").getArray("firstBatch").getValues();
    }

    private void assertContents(final String documents) {
        assertEquals(BsonDocument.parse("{v: " + documents + "}").getArray("v").getValues(), contents());
    }

    private static List<Integer> writeErrorCodes(final BsonDocument response) {
        return response.getArray("writeErrors").stream()
                .map(error -> error.asDocument().getInt32("code").getValue())
                .toList();
    }

    private static void assertOk(final BsonDocument response) {
        assertEquals(1.0, response.get("ok").asNumber().doubleValue(), response::toJson);
    }

    private static void assertError(final BsonDocument response, final int code, final String codeName) {
        assertEquals(0.0, response.get("ok").asNumber().doubleValue(), response::toJson);
        assertEquals(code, response.getInt32("code").getValue(), response::toJson);
        assertEquals(codeName, response.getString("codeName").getValue(), response::toJson);
    }
}
