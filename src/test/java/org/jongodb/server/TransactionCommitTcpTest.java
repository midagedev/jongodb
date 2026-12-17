package org.jongodb.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Updates;
import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TransactionCommitTcpTest {
    private TcpMongoServer server;
    private MongoClient client;
    private MongoDatabase database;
    private MongoCollection<Document> items;
    private ClientSession session;

    @BeforeEach
    void start() {
        server = TcpMongoServer.inMemoryReplicaSet("127.0.0.1", 0);
        server.start();
        client = MongoClients.create(server.connectionString("app"));
        database = client.getDatabase("app");
        items = database.getCollection("items");
        items.insertMany(List.of(
                new Document("_id", 1).append("n", 1),
                new Document("_id", 2).append("n", 2),
                new Document("_id", 3).append("n", 3)));
        items.createIndex(Indexes.ascending("n"), new IndexOptions().unique(true));
        session = client.startSession();
    }

    @AfterEach
    void stop() {
        session.close();
        client.close();
        server.close();
    }

    @Test
    void conflictInOneCollectionDiscardsTheOthersToo() {
        for (final String name : List.of("a", "b", "c", "d")) {
            database.getCollection(name).insertOne(new Document("_id", 1).append("n", 0));
        }
        session.startTransaction();
        for (final String name : List.of("a", "b", "c", "d", "created")) {
            database.getCollection(name)
                    .updateOne(session, Filters.eq(1), Updates.inc("n", 1), new com.mongodb.client.model.UpdateOptions()
                            .upsert(true));
        }
        database.getCollection("c").updateOne(Filters.eq(1), Updates.set("n", 10));

        assertConflict(session::commitTransaction);
        for (final String name : List.of("a", "b", "d")) {
            assertEquals(0, database.getCollection(name).find().first().get("n"), name);
        }
        assertEquals(10, database.getCollection("c").find().first().get("n"));
        assertTrue(!database.listCollectionNames().into(new ArrayList<>()).contains("created"));
        items.insertOne(new Document("_id", 4).append("n", 4));
    }

    @Test
    void uniqueKeyTakenMeanwhileIsAConflictAndTheRetryReportsTheDuplicate() {
        session.startTransaction();
        items.insertOne(session, new Document("_id", 10).append("n", 10));
        items.insertOne(new Document("_id", 11).append("n", 10));
        assertConflict(session::commitTransaction);

        session.startTransaction();
        final MongoException duplicate = assertThrows(
                MongoException.class, () -> items.insertOne(session, new Document("_id", 10).append("n", 10)));
        assertEquals(11000, duplicate.getCode());
        session.abortTransaction();
        assertEquals(1, items.countDocuments(Filters.eq("n", 10)));
    }

    @Test
    void committedDocumentsKeepTheirPlaceAndFreeTheirKeys() {
        session.startTransaction();
        items.updateOne(session, Filters.eq(1), Updates.set("n", 20));
        items.deleteOne(session, Filters.eq(2));
        items.insertOne(session, new Document("_id", 5).append("n", 2));
        items.insertOne(new Document("_id", 4).append("n", 4));
        session.commitTransaction();

        assertEquals(
                List.of(
                        new Document("_id", 1).append("n", 20),
                        new Document("_id", 3).append("n", 3),
                        new Document("_id", 4).append("n", 4),
                        new Document("_id", 5).append("n", 2)),
                items.find().into(new ArrayList<>()));
        items.insertOne(new Document("_id", 6).append("n", 1));
        assertEquals(11000, assertThrows(
                        MongoException.class, () -> items.insertOne(new Document("_id", 7).append("n", 2)))
                .getCode());
        assertEquals(5, items.find(Filters.eq("n", 2)).first().get("_id"));
    }

    @Test
    void openTransactionKeepsItsSnapshot() {
        session.startTransaction();
        assertEquals(3, items.countDocuments(session));
        items.updateMany(Filters.gt("_id", 0), Updates.mul("n", 10));
        items.deleteOne(Filters.eq(3));
        assertEquals(2, items.find(session, Filters.eq(2)).first().get("n"));
        assertEquals(1, items.countDocuments(session, Filters.eq("n", 3)));
        assertEquals(0, items.countDocuments(session, Filters.eq("n", 20)));
        items.insertOne(session, new Document("_id", 9).append("n", 9));
        session.commitTransaction();
        assertEquals(3, items.countDocuments());
        assertEquals(20, items.find(Filters.eq(2)).first().get("n"));
    }

    private static void assertConflict(final Runnable commit) {
        final MongoException conflict = assertThrows(MongoException.class, commit::run);
        assertEquals(112, conflict.getCode());
        assertTrue(conflict.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL));
    }
}
