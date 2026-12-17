package org.jongodb.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.CursorType;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.CollationStrength;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;
import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Views, capped collections, and default collations. Expected values were recorded from MongoDB 7.0. */
class CollectionOptionsTcpTest {
    private static final Collation IGNORE_CASE =
            Collation.builder().locale("en").collationStrength(CollationStrength.SECONDARY).build();

    private TcpMongoServer server;
    private MongoClient client;
    private MongoDatabase database;

    @BeforeEach
    void start() {
        server = TcpMongoServer.inMemory();
        server.start();
        client = MongoClients.create(server.connectionString("app"));
        database = client.getDatabase("app");
    }

    @AfterEach
    void stop() {
        client.close();
        server.close();
    }

    @Test
    void viewReadsThroughItsPipeline() {
        seedItems();
        final MongoCollection<Document> view = createView();
        assertEquals(List.of(2, 3), ids(view));
        assertEquals(
                new Document("_id", 3).append("d", 6),
                view.find(Filters.gt("d", 4)).projection(new Document("d", 1)).first());
        assertEquals(List.of(3, 2), ids(view.find().sort(Sorts.descending("n"))));
        assertEquals(1, view.countDocuments(Filters.eq("d", 4)));
        assertEquals(2, view.estimatedDocumentCount());
        assertEquals(List.of(4, 6), view.distinct("d", Integer.class).into(new ArrayList<>()));

        database.createView("doubles", "recent", List.of(Aggregates.project(new Document("d", 1))));
        assertEquals(new Document("_id", 2).append("d", 4), database.getCollection("doubles").find().first());

        database.getCollection("refs").insertOne(new Document("_id", 1).append("ref", 2));
        final Document joined = database.getCollection("refs")
                .aggregate(List.of(Aggregates.lookup("recent", "ref", "_id", "item")))
                .first();
        assertEquals(4, joined.getList("item", Document.class).get(0).get("d"));

        items().insertOne(new Document("_id", 4).append("n", 4));
        assertEquals(List.of(2, 3, 4), ids(view));
        view.drop();
        assertEquals(List.of(), ids(database.getCollection("doubles")));
    }

    @Test
    void viewRefusesWritesAndIndexes() {
        seedItems();
        final MongoCollection<Document> view = createView();
        assertEquals(
                166, assertThrows(MongoWriteException.class, () -> view.insertOne(new Document())).getCode());
        assertEquals(
                166,
                assertThrows(MongoWriteException.class, () -> view.updateOne(Filters.eq(2), Updates.set("n", 9)))
                        .getCode());
        assertEquals(166, commandError(() -> view.createIndex(Indexes.ascending("n"))));
        assertEquals(166, commandError(() -> view.findOneAndDelete(Filters.eq(2))));
        assertEquals(
                166, commandError(() -> items().aggregate(List.of(Aggregates.out("recent"))).toCollection()));
        assertEquals(48, commandError(() -> database.createCollection("recent")));
        assertEquals(5, commandError(() -> database.createView("loop", "loop", List.of())));
        assertEquals(
                167, commandError(() -> database.createView("bad", "items", List.of(Aggregates.out("other")))));
        assertEquals(3, items().countDocuments());
    }

    @Test
    void listsViewsAndCollections() {
        seedItems();
        createView();
        final Document listed = database.listCollections().filter(Filters.eq("type", "view")).first();
        assertEquals("recent", listed.get("name"));
        assertEquals("items", listed.get("options", Document.class).get("viewOn"));
        assertEquals(new Document("readOnly", true), listed.get("info"));
        assertFalse(listed.containsKey("idIndex"));
    }

    @Test
    void cappedCollectionDropsItsOldestDocuments() {
        database.createCollection("log", new CreateCollectionOptions().capped(true).sizeInBytes(4096).maxDocuments(2));
        final MongoCollection<Document> log = database.getCollection("log");
        log.insertMany(List.of(new Document("_id", 1), new Document("_id", 2), new Document("_id", 3)));
        assertEquals(List.of(2, 3), ids(log));
        log.insertOne(new Document("_id", 1));
        assertEquals(List.of(3, 1), ids(log));

        database.createCollection("bytes", new CreateCollectionOptions().capped(true).sizeInBytes(300));
        final MongoCollection<Document> bytes = database.getCollection("bytes");
        for (int id = 1; id <= 6; id++) {
            bytes.insertOne(new Document("_id", id).append("p", "x".repeat(70)));
        }
        assertEquals(List.of(4, 5, 6), ids(bytes));
        bytes.insertOne(new Document("_id", 50).append("p", "x".repeat(400)));
        assertEquals(List.of(50), ids(bytes));

        final Document stats = database.runCommand(new Document("collStats", "log"));
        assertEquals(true, stats.get("capped"));
        assertEquals(2, ((Number) stats.get("max")).intValue());
        assertEquals(
                67,
                commandError(() -> log.createIndex(
                        Indexes.ascending("at"), new IndexOptions().expireAfter(1L, java.util.concurrent.TimeUnit.SECONDS))));
        assertEquals(72, commandError(() -> database.runCommand(new Document("create", "x").append("capped", true))));
    }

    @Test
    void tailableCursorContinuesWithNewDocuments() {
        database.createCollection("log", new CreateCollectionOptions().capped(true).sizeInBytes(4096).maxDocuments(3));
        final MongoCollection<Document> log = database.getCollection("log");
        log.insertOne(new Document("_id", 1).append("kind", "a"));
        try (MongoCursor<Document> cursor =
                log.find(Filters.eq("kind", "a")).cursorType(CursorType.Tailable).iterator()) {
            assertEquals(1, cursor.next().get("_id"));
            assertNull(cursor.tryNext());
            log.insertMany(List.of(
                    new Document("_id", 2).append("kind", "b"), new Document("_id", 3).append("kind", "a")));
            assertEquals(3, cursor.tryNext().get("_id"));
            log.insertMany(List.of(
                    new Document("_id", 4), new Document("_id", 5), new Document("_id", 6), new Document("_id", 7)));
            assertEquals(136, commandError(cursor::tryNext));
        }
        seedItems();
        assertEquals(2, commandError(() -> items().find().cursorType(CursorType.Tailable).first()));
    }

    @Test
    void defaultCollationAppliesToCommandsWithoutOne() {
        database.createCollection("names", new CreateCollectionOptions().collation(IGNORE_CASE));
        final MongoCollection<Document> names = database.getCollection("names");
        names.insertMany(List.of(new Document("_id", 1).append("s", "a"), new Document("_id", 2).append("s", "A")));
        assertEquals(List.of(1, 2), ids(names.find(Filters.eq("s", "a"))));
        assertEquals(
                List.of(1), ids(names.find(Filters.eq("s", "a")).collation(Collation.builder().locale("simple").build())));
        assertEquals(2, names.countDocuments(Filters.eq("s", "a")));
        assertEquals(2, names.updateMany(Filters.eq("s", "a"), Updates.set("x", 1)).getModifiedCount());
        assertEquals(11000, commandError(() -> names.createIndex(Indexes.ascending("s"), new IndexOptions().unique(true))));
        names.createIndex(Indexes.ascending("s"));
        for (final Document index : names.listIndexes()) {
            assertEquals(2, index.get("collation", Document.class).get("strength"));
        }
        names.insertOne(new Document("_id", "q"));
        assertThrows(MongoWriteException.class, () -> names.insertOne(new Document("_id", "Q")));
        assertEquals(4, names.countDocuments() + names.deleteOne(Filters.eq("_id", "Q")).getDeletedCount());
    }

    @Test
    void exportedStateKeepsOptions(@TempDir final java.nio.file.Path directory) {
        seedItems();
        createView();
        database.createCollection(
                "log", new CreateCollectionOptions().capped(true).sizeInBytes(4096).maxDocuments(1).collation(IGNORE_CASE));
        final String path = directory.resolve("dump").toString();
        client.getDatabase("admin").runCommand(new Document("jongodbState", "export").append("path", path));
        database.drop();
        client.getDatabase("admin").runCommand(new Document("jongodbState", "import").append("path", path));
        assertEquals(List.of(2, 3), ids(database.getCollection("recent")));
        final MongoCollection<Document> log = database.getCollection("log");
        log.insertMany(List.of(new Document("_id", "a"), new Document("_id", "b")));
        assertEquals(1, log.countDocuments(Filters.eq("_id", "B")));
        assertTrue(database.runCommand(new Document("collStats", "log")).getBoolean("capped"));
        assertEquals(1, log.countDocuments());
    }

    private MongoCollection<Document> items() {
        return database.getCollection("items");
    }

    private void seedItems() {
        items().insertMany(List.of(
                new Document("_id", 1).append("n", 1),
                new Document("_id", 2).append("n", 2),
                new Document("_id", 3).append("n", 3)));
    }

    private MongoCollection<Document> createView() {
        database.createView("recent", "items", List.of(
                Aggregates.match(Filters.gte("n", 2)),
                new Document("$set", new Document("d", new Document("$multiply", List.of("$n", 2))))));
        return database.getCollection("recent");
    }

    private static List<Object> ids(final MongoCollection<Document> collection) {
        return ids(collection.find());
    }

    private static List<Object> ids(final Iterable<Document> documents) {
        final List<Object> ids = new ArrayList<>();
        documents.forEach(document -> ids.add(document.get("_id")));
        return ids;
    }

    private static int commandError(final org.junit.jupiter.api.function.Executable command) {
        return assertThrows(com.mongodb.MongoException.class, command).getCode();
    }
}
