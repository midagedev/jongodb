package org.jongodb.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import java.util.List;
import org.bson.BsonDocument;
import org.bson.Document;
import org.jongodb.command.CommandStore;
import org.junit.jupiter.api.Test;

class UnexpectedFailureTest {
    @Test
    void anUnexpectedFailureAnswersWithAnErrorAndKeepsTheConnection() {
        final CommandStore failing = new CommandStore() {
            @Override
            public int insert(final String database, final String collection, final List<BsonDocument> documents) {
                return documents.size();
            }

            @Override
            public List<BsonDocument> find(
                    final String database, final String collection, final BsonDocument filter) {
                throw new IllegalStateException("boom");
            }
        };
        try (TcpMongoServer server = new TcpMongoServer(failing)) {
            server.start();
            try (MongoClient client = MongoClients.create(server.connectionString("app"))) {
                final MongoDatabase database = client.getDatabase("app");
                final MongoCommandException failure = assertThrows(
                        MongoCommandException.class, () -> database.runCommand(new Document("find", "items")));
                assertEquals(1, failure.getErrorCode());
                assertEquals("InternalError", failure.getErrorCodeName());
                assertEquals(1.0, database.runCommand(new Document("ping", 1)).get("ok"));
            }
        }
    }
}
