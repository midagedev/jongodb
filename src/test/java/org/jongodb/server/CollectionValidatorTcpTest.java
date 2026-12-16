package org.jongodb.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoWriteException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.InsertOneOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.ValidationLevel;
import com.mongodb.client.model.ValidationOptions;
import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CollectionValidatorTcpTest {
    private static final Document SCHEMA = Document.parse(
            "{$jsonSchema: {bsonType: 'object', required: ['name'], properties: {name: {bsonType: 'string'}}}}");

    private TcpMongoServer server;
    private MongoClient client;
    private MongoDatabase database;
    private MongoCollection<Document> users;

    @BeforeEach
    void createCollection() {
        server = TcpMongoServer.inMemoryReplicaSet("127.0.0.1", 0, "rs-validator");
        server.start();
        client = MongoClients.create(server.connectionString("app"));
        database = client.getDatabase("app");
        database.createCollection(
                "users", new CreateCollectionOptions().validationOptions(new ValidationOptions().validator(SCHEMA)));
        users = database.getCollection("users");
    }

    @AfterEach
    void close() {
        client.close();
        server.close();
    }

    @Test
    void writesRaiseDriverExceptionsWithErrInfo() {
        users.insertOne(user(1, "ada"));

        final MongoWriteException insert =
                assertThrows(MongoWriteException.class, () -> users.insertOne(new Document("_id", 2)));
        assertEquals(121, insert.getCode());
        assertEquals("Document failed validation", insert.getError().getMessage());
        assertEquals(2, insert.getError().getDetails().getInt32("failingDocumentId").getValue());
        assertEquals(
                "$jsonSchema",
                insert.getError().getDetails().getDocument("details").getString("operatorName").getValue());

        final Document invalid = Document.parse("{$set: {name: 5}}");
        assertEquals(
                121,
                assertThrows(MongoWriteException.class, () -> users.updateOne(new Document("_id", 1), invalid)).getCode());
        assertEquals(
                121,
                assertThrows(MongoWriteException.class, () -> users.replaceOne(new Document("_id", 1), new Document("age", 1)))
                        .getCode());
        final MongoCommandException findAndModify = assertThrows(
                MongoCommandException.class, () -> users.findOneAndUpdate(new Document("_id", 1), invalid));
        assertEquals(121, findAndModify.getErrorCode());
        assertEquals("DocumentValidationFailure", findAndModify.getErrorCodeName());
        assertEquals(List.of(user(1, "ada")), users.find().into(new ArrayList<>()));
    }

    @Test
    void batchesKeepAcceptedDocuments() {
        final MongoBulkWriteException insertMany = assertThrows(
                MongoBulkWriteException.class,
                () -> users.insertMany(
                        List.of(new Document("_id", 1), user(2, "ada"), new Document("_id", 3)),
                        new InsertManyOptions().ordered(false)));
        assertEquals(1, insertMany.getWriteResult().getInsertedCount());
        assertEquals(List.of(0, 2), insertMany.getWriteErrors().stream().map(e -> e.getIndex()).toList());

        final MongoBulkWriteException bulkWrite = assertThrows(
                MongoBulkWriteException.class,
                () -> users.bulkWrite(List.of(
                        new InsertOneModel<>(user(4, "bob")),
                        new UpdateOneModel<>(new Document("_id", 2), Document.parse("{$unset: {name: 1}}")),
                        new InsertOneModel<>(user(5, "eve")))));
        assertEquals(1, bulkWrite.getWriteErrors().get(0).getIndex());
        assertEquals(121, bulkWrite.getWriteErrors().get(0).getCode());
        assertEquals(2, users.countDocuments());
    }

    @Test
    void bypassAndCollModApply() {
        users.insertOne(new Document("_id", 1), new InsertOneOptions().bypassDocumentValidation(true));
        database.runCommand(new Document("collMod", "users").append("validationLevel", "moderate"));
        users.updateOne(new Document("_id", 1), Document.parse("{$set: {z: 1}}"));
        assertThrows(MongoWriteException.class, () -> users.insertOne(new Document("_id", 2)));

        final Document options = database.listCollections().first().get("options", Document.class);
        assertEquals(SCHEMA, options.get("validator"));
        assertEquals(ValidationLevel.MODERATE.getValue(), options.getString("validationLevel"));
        assertEquals("error", options.getString("validationAction"));
    }

    @Test
    void transactionsCheckWritesAndKeepTheValidator() {
        try (ClientSession session = client.startSession()) {
            session.startTransaction();
            users.insertOne(session, user(1, "ada"));
            final MongoWriteException rejected =
                    assertThrows(MongoWriteException.class, () -> users.insertOne(session, new Document("_id", 2)));
            assertEquals(121, rejected.getCode());
            session.abortTransaction();
            assertEquals(0, users.countDocuments());

            session.startTransaction();
            users.insertOne(session, user(1, "ada"));
            database.runCommand(new Document("collMod", "users").append("validator", Document.parse("{name: {$ne: 'bob'}}")));
            session.commitTransaction();
        }
        assertEquals(1, users.countDocuments());
        assertThrows(MongoWriteException.class, () -> users.insertOne(user(3, "bob")));
        users.insertOne(new Document("_id", 4));
    }

    @Test
    void commitIsRetriedWhenTheValidatorChangedAgainstItsWrites() {
        try (ClientSession session = client.startSession()) {
            session.startTransaction();
            users.insertOne(session, user(1, "bob"));
            database.runCommand(new Document("collMod", "users").append("validator", Document.parse("{name: {$ne: 'bob'}}")));
            final MongoCommandException conflict =
                    assertThrows(MongoCommandException.class, session::commitTransaction);
            assertEquals(112, conflict.getErrorCode());
            assertTrue(conflict.hasErrorLabel("TransientTransactionError"));
        }
        assertEquals(0, users.countDocuments());
    }

    private static Document user(final int id, final String name) {
        return new Document("_id", id).append("name", name);
    }
}
