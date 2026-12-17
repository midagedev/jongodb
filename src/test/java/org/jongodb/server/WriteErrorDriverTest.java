package org.jongodb.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.CollationStrength;
import com.mongodb.client.model.DeleteOneModel;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import java.util.List;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Failures of single statements must reach applications as the exception types a real server causes. */
class WriteErrorDriverTest {
    private TcpMongoServer server;
    private MongoClient client;
    private MongoCollection<Document> users;

    @BeforeEach
    void start() {
        server = TcpMongoServer.inMemory();
        server.start();
        client = MongoClients.create(server.connectionString("app"));
        users = client.getDatabase("app").getCollection("users");
        users.createIndex(new Document("email", 1), new IndexOptions().unique(true));
        users.insertMany(List.of(
                new Document("_id", 1).append("email", "a").append("n", 1),
                new Document("_id", 2).append("email", "b").append("n", "text")));
    }

    @AfterEach
    void stop() {
        client.close();
        server.close();
    }

    @Test
    void duplicateKeyInUpdateUpsertAndReplaceIsAWriteException() {
        final Document duplicate = new Document("$set", new Document("email", "a"));
        assertEquals(11000, writeErrorCode(() -> users.updateOne(Filters.eq(2), duplicate)));
        assertEquals(
                11000, writeErrorCode(() -> users.updateOne(Filters.eq(3), duplicate, new UpdateOptions().upsert(true))));
        assertEquals(11000, writeErrorCode(() -> users.replaceOne(Filters.eq(2), new Document("email", "a"))));
        // findAndModify reports a command error on the server too.
        assertEquals(
                11000,
                assertThrows(MongoCommandException.class, () -> users.findOneAndUpdate(Filters.eq(2), duplicate))
                        .getErrorCode());
    }

    @Test
    void duplicateKeyNamesCollectionIndexAndKey() {
        final MongoWriteException error =
                assertThrows(MongoWriteException.class, () -> users.insertOne(new Document("_id", 9).append("email", "a")));
        assertEquals(
                "E11000 duplicate key error collection: app.users index: email_1 dup key: { email: \"a\" }",
                error.getError().getMessage());
        final Document command = client.getDatabase("app").runCommand(
                new Document("insert", "users").append("documents", List.of(new Document("_id", 1))));
        final Document entry = command.getList("writeErrors", Document.class).get(0);
        assertEquals(new Document("_id", 1), entry.get("keyPattern"));
        assertEquals(new Document("_id", 1), entry.get("keyValue"));
    }

    @Test
    void multiUpdateKeepsDocumentsUpdatedBeforeTheFailure() {
        assertEquals(14, writeErrorCode(() -> users.updateMany(new Document(), Updates.inc("n", 1))));
        assertEquals(2, users.find(Filters.eq(1)).first().getInteger("n"));
    }

    @Test
    void rejectedUpdatesCarryTheServerCode() {
        assertEquals(14, writeErrorCode(() -> users.updateOne(Filters.eq(2), Updates.inc("n", 1))));
        assertEquals(66, writeErrorCode(() -> users.updateOne(Filters.eq(2), Updates.set("_id", 9))));
        assertEquals(28, writeErrorCode(() -> users.updateOne(Filters.eq(2), Updates.set("n.x", 9))));
        assertEquals(
                40,
                writeErrorCode(() -> users.updateOne(
                        Filters.eq(2), Updates.combine(Updates.set("n", 1), Updates.inc("n", 1)))));
        assertEquals(
                9, writeErrorCode(() -> users.updateOne(Filters.eq(2), new Document("$bad", new Document("n", 1)))));
        assertEquals(
                9, writeErrorCode(() -> users.updateOne(Filters.eq(2), new Document("$setOnInsert", 1))));
        assertEquals(
                2,
                writeErrorCode(() -> users.updateOne(
                        Filters.eq(2), Updates.set("n", 1), new UpdateOptions().hintString("missing"))));
    }

    @Test
    void collationSelectsTheDocumentsOfUpdatesAndDeletes() {
        final Collation ignoreCase =
                Collation.builder().locale("en").collationStrength(CollationStrength.SECONDARY).build();
        users.insertMany(List.of(
                new Document("_id", "A").append("email", "x").append("tag", "Red"),
                new Document("_id", "a").append("email", "y").append("tag", "red")));

        assertEquals(
                2,
                users.updateMany(
                                Filters.eq("tag", "RED"),
                                Updates.set("n", 1),
                                new UpdateOptions().collation(ignoreCase))
                        .getMatchedCount());
        assertEquals(
                "a",
                users.findOneAndUpdate(
                                Filters.eq("tag", "RED"),
                                Updates.set("seen", true),
                                new FindOneAndUpdateOptions()
                                        .collation(ignoreCase)
                                        .sort(new Document("email", -1))
                                        .returnDocument(ReturnDocument.AFTER))
                        .get("_id"));
        // The update touched only the document it returned, although "_id" values are equal under the collation.
        assertEquals(1, users.countDocuments(Filters.eq("seen", true)));
        assertEquals(
                2,
                users.deleteMany(Filters.eq("tag", "RED"), new DeleteOptions().collation(ignoreCase))
                        .getDeletedCount());
    }

    @Test
    void malformedFilterInUpdateAndDeleteIsAWriteException() {
        final Document malformed = new Document("$bad", 1);
        assertEquals(2, writeErrorCode(() -> users.updateOne(malformed, Updates.set("n", 1))));
        assertEquals(2, writeErrorCode(() -> users.deleteOne(malformed)));
        assertEquals(2, users.countDocuments());
    }

    @Test
    void bulkWriteKeepsCountsAndHonoursOrdered() {
        final List<UpdateOneModel<Document>> updates = List.of(
                new UpdateOneModel<>(Filters.eq(1), Updates.set("m", 1)),
                new UpdateOneModel<>(Filters.eq(2), Updates.set("email", "a")),
                new UpdateOneModel<>(Filters.eq(2), Updates.set("m", 1)));

        final MongoBulkWriteException ordered =
                assertThrows(MongoBulkWriteException.class, () -> users.bulkWrite(updates));
        assertEquals(1, ordered.getWriteResult().getModifiedCount());
        assertEquals(1, ordered.getWriteErrors().get(0).getIndex());

        final MongoBulkWriteException unordered = assertThrows(
                MongoBulkWriteException.class,
                () -> users.bulkWrite(updates, new BulkWriteOptions().ordered(false)));
        assertEquals(2, unordered.getWriteResult().getMatchedCount());
        assertEquals(1, users.find(Filters.eq(2)).first().getInteger("m"));

        final MongoBulkWriteException deletes = assertThrows(
                MongoBulkWriteException.class,
                () -> users.bulkWrite(
                        List.of(
                                new DeleteOneModel<>(new Document("$bad", 1)),
                                new DeleteOneModel<>(Filters.eq(1))),
                        new BulkWriteOptions().ordered(false)));
        assertEquals(1, deletes.getWriteResult().getDeletedCount());
    }

    @Test
    void writesThatMatchNothingDoNotCreateTheCollection() {
        final MongoCollection<Document> missing = client.getDatabase("app").getCollection("missing");
        missing.updateOne(Filters.eq(1), Updates.set("a", 1));
        missing.deleteMany(new Document());
        assertEquals(2, writeErrorCode(() -> missing.deleteOne(new Document("$bad", 1))));

        assertEquals(
                List.of("users"), client.getDatabase("app").listCollectionNames().into(new java.util.ArrayList<>()));
    }

    @Test
    void invalidIdTypesAreRejected() {
        assertEquals(53, writeErrorCode(() -> users.insertOne(new Document("_id", List.of(1)).append("email", "x"))));
        assertEquals(
                52, writeErrorCode(() -> users.insertOne(new Document("_id", new Document("$a", 1)).append("email", "x"))));
    }

    @Test
    void indexListingHasTheServerShape() {
        users.createIndex(
                new Document("at", 1), new IndexOptions().expireAfter(60L, java.util.concurrent.TimeUnit.SECONDS));
        final List<Document> indexes = users.listIndexes().into(new java.util.ArrayList<>());

        assertEquals(new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_"), indexes.get(0));
        assertEquals(60, indexes.get(2).get("expireAfterSeconds"));
        assertEquals(
                26,
                assertThrows(
                                MongoCommandException.class,
                                () -> client.getDatabase("app").runCommand(new Document("listIndexes", "missing")))
                        .getErrorCode());
        client.getDatabase("app").getCollection("missing").drop();
        client.getDatabase("app").createCollection("users");
    }

    private static int writeErrorCode(final org.junit.jupiter.api.function.Executable operation) {
        return assertThrows(MongoWriteException.class, operation).getError().getCode();
    }
}
