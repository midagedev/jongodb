package org.jongodb.engine;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.bson.Document;
import org.jongodb.engine.CollectionStore.ValidationOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CollectionValidatorTest {
    private static final ValidationOptions POSITIVE = options("{n: {$gt: 0}}");

    @ParameterizedTest
    @ValueSource(strings = {
        "{a: {$near: [0, 0]}}",
        "{a: {$geoWithin: {$center: [[0, 0], 1]}}}",
        "{a: /[[:alpha:]]/}",
        "{$or: [{a: 1}, {b: {$near: [0, 0]}}]}",
        "{a: {$elemMatch: {b: {$near: [0, 0]}}}}",
        "{$expr: {$function: {body: 'x', args: [], lang: 'js'}}}",
        // The evaluator would not reach the unsupported operator for a document without x.
        "{$expr: {$cond: [{$eq: ['$x', 1]}, {$tsSecond: '$x'}, true]}}",
        "{$expr: {$and: [false, {$tsSecond: '$x'}]}}",
    })
    void rejectsWhatTheMatcherCannotEvaluate(final String validator) {
        final InMemoryEngineStore engine = new InMemoryEngineStore();
        assertThrows(UnsupportedFeatureException.class, () -> engine.createCollection("app", "c", options(validator)));
        assertEquals(List.of(), engine.listCollectionNames("app"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{$expr: {$gt: [{$strLenCP: '$name'}, 2]}}",
        "{$expr: {$allElementsTrue: [{$map: {input: '$items', as: 'i', in: {$gt: ['$$i.qty', 0]}}}]}}",
        "{$expr: {$eq: ['$kind', {$literal: {$unknown: 1}}]}}",
        "{$comment: 'why', a: {$exists: 1}}",
        "{a: {$type: ['string', 'null']}}",
    })
    void acceptsExpressionsThatOnlyFailForAnEmptyDocument(final String validator) {
        assertDoesNotThrow(() -> new InMemoryEngineStore().createCollection("app", "c", options(validator)));
    }

    @Test
    void expressionThatCannotBeEvaluatedFailsValidation() {
        final CollectionStore store = collection(new InMemoryEngineStore(), options("{$expr: {$gt: [{$divide: [1, '$n']}, 0]}}"));
        store.insertMany(List.of(new Document("_id", 1).append("n", 2)));

        final DocumentValidationException error = assertThrows(
                DocumentValidationException.class,
                () -> store.insertMany(List.of(new Document("_id", 2).append("n", 0))));
        assertEquals("$expr", error.errInfo().get("details", Document.class).getString("operatorName"));
        assertEquals(1, store.findAll().size());
    }

    @Test
    void multiUpdateKeepsDocumentsUpdatedBeforeTheRejectedOne() {
        final CollectionStore store = collection(new InMemoryEngineStore(), options("{n: {$lt: 10}}"));
        store.insertMany(List.of(number(1, 1), number(2, 9), number(3, 3)));

        final DocumentValidationException error = assertThrows(
                DocumentValidationException.class,
                () -> store.update(new Document(), Document.parse("{$inc: {n: 2}}"), true, false));

        assertEquals(2, error.errInfo().get("failingDocumentId"));
        assertEquals(List.of(number(1, 3), number(2, 9), number(3, 3)), store.findAll());
    }

    @Test
    void matchesFieldsTheWayTheServerDoes() {
        assertAccepts("{a: {$all: [1]}}", "{a: 1}");
        assertRejects("{a: {$all: []}}", "{a: [1]}");
        assertAccepts("{a: {$in: [{b: 1}]}}", "{a: [{b: 1}, {b: 2}]}");
        assertAccepts("{a: {$mod: [2, 0]}}", "{a: 2.5}");
        assertRejects("{a: {$gt: 1}}", "{a: {$numberDouble: 'NaN'}}");
    }

    @Test
    void snapshotKeepsValidatorAndPublishKeepsConcurrentCollMod() {
        final InMemoryEngineStore live = new InMemoryEngineStore();
        final CollectionStore store = collection(live, POSITIVE);
        final InMemoryEngineStore baseline = live.snapshot();
        final InMemoryEngineStore transaction = baseline.snapshot();

        assertThrows(
                DocumentValidationException.class,
                () -> transaction.collection("app", "c").insertMany(List.of(number(1, -1))));
        transaction.collection("app", "c").insertMany(List.of(number(1, 5)));

        final ValidationOptions changed = new ValidationOptions(Document.parse("{n: {$gt: 2}}"), "moderate", null);
        store.modifyValidation(changed);
        live.mergeTransactionSnapshot(baseline, transaction);

        assertEquals(List.of(number(1, 5)), store.findAll());
        assertEquals(
                new ValidationOptions(Document.parse("{n: {$gt: 2}}"), "moderate", "error"),
                live.collection("app", "c").validationOptions());
    }

    @Test
    void publishConflictsWhenTheChangedValidatorRejectsAWrittenDocument() {
        final InMemoryEngineStore live = new InMemoryEngineStore();
        final CollectionStore store = collection(live, POSITIVE);
        store.insertMany(List.of(number(1, 1)));
        final InMemoryEngineStore baseline = live.snapshot();
        final InMemoryEngineStore transaction = baseline.snapshot();
        transaction.collection("app", "c").insertMany(List.of(number(2, 1)));
        store.modifyValidation(options("{n: {$gt: 2}}"));

        assertThrows(WriteConflictException.class, () -> live.mergeTransactionSnapshot(baseline, transaction));
        assertEquals(List.of(number(1, 1)), store.findAll());
    }

    @Test
    void renameKeepsDropAndRestoreReplaceTheValidator() {
        final InMemoryEngineStore engine = new InMemoryEngineStore();
        collection(engine, POSITIVE);
        final InMemoryEngineStore saved = engine.snapshot();

        engine.renameCollection("app", "c", "app", "renamed", false);
        assertEquals(POSITIVE, engine.collection("app", "renamed").validationOptions());
        engine.dropCollection("app", "renamed");
        assertEquals(ValidationOptions.NONE, engine.collection("app", "renamed").validationOptions());

        engine.restoreFrom(saved);
        assertEquals(POSITIVE, engine.collection("app", "c").validationOptions());
        engine.replaceWith(new InMemoryEngineStore());
        assertEquals(ValidationOptions.NONE, engine.collection("app", "c").validationOptions());
    }

    @Test
    void stateFilesRoundTripValidationOptions(@TempDir final Path dir) {
        final InMemoryEngineStore source = new InMemoryEngineStore();
        final ValidationOptions validation = new ValidationOptions(
                Document.parse("{$jsonSchema: {properties: {n: {bsonType: 'long', minimum: {$numberLong: '1'}}}}, name: /^a/i}"),
                "moderate",
                "error");
        // A stored document may violate the validator, so loading must not check it.
        collection(source, validation).insertMany(List.of(number(1, 1).append("name", "a")), true);
        collection(source, "plain", ValidationOptions.NONE);
        EngineStateFiles.export(source, dir.resolve("dump"));

        final InMemoryEngineStore loaded = new InMemoryEngineStore();
        EngineStateFiles.load(loaded, dir.resolve("dump"));

        assertEquals(validation, loaded.collection("app", "c").validationOptions());
        assertEquals(ValidationOptions.NONE, loaded.collection("app", "plain").validationOptions());
        assertEquals(1, loaded.collection("app", "c").findAll().size());
        assertThrows(
                DocumentValidationException.class,
                () -> loaded.collection("app", "c").insertMany(List.of(number(2, 1).append("name", "a"))));
    }

    @Test
    void loadingADumpWithAnUnsupportedValidatorFails(@TempDir final Path dir) throws IOException {
        Files.createDirectories(dir.resolve("app"));
        Files.write(dir.resolve("app/c.bson"), new byte[0]);
        Files.writeString(
                dir.resolve("app/c.metadata.json"),
                "{\"options\": {\"validator\": {\"a\": {\"$near\": [0, 0]}}}, \"indexes\": []}");
        final IllegalArgumentException error = assertThrows(
                IllegalArgumentException.class, () -> EngineStateFiles.load(new InMemoryEngineStore(), dir));
        assertEquals(
                "cannot load the validator of app.c: $near is not supported",
                error.getMessage());
    }

    private static void assertAccepts(final String validator, final String document) {
        assertDoesNotThrow(() -> insertInto(validator, document));
    }

    private static void assertRejects(final String validator, final String document) {
        assertThrows(DocumentValidationException.class, () -> insertInto(validator, document));
    }

    private static void insertInto(final String validator, final String document) {
        collection(new InMemoryEngineStore(), options(validator)).insertMany(List.of(Document.parse(document)));
    }

    private static CollectionStore collection(final InMemoryEngineStore engine, final ValidationOptions validation) {
        return collection(engine, "c", validation);
    }

    private static CollectionStore collection(
            final InMemoryEngineStore engine, final String name, final ValidationOptions validation) {
        engine.createCollection("app", name, validation);
        return engine.collection("app", name);
    }

    private static ValidationOptions options(final String validator) {
        return new ValidationOptions(Document.parse(validator), null, null);
    }

    private static Document number(final int id, final int n) {
        return new Document("_id", id).append("n", n);
    }
}
