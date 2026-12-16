package org.jongodb.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DecimalNumbersTcpTest {
    private TcpMongoServer server;
    private MongoClient client;
    private MongoCollection<Document> items;

    @BeforeEach
    void start() {
        server = TcpMongoServer.inMemory();
        server.start();
        client = MongoClients.create(server.connectionString("app"));
        items = client.getDatabase("app").getCollection("items");
    }

    @AfterEach
    void stop() {
        client.close();
        server.close();
    }

    @Test
    void incAndMulKeepDecimalFieldsExact() {
        assertEquals(decimal("2.25"), afterUpdate(decimal("1.25"), "$inc", 1));
        assertEquals(decimal("1.35"), afterUpdate(decimal("1.25"), "$inc", decimal("0.10")));
        assertEquals(decimal("7.5"), afterUpdate(7, "$inc", decimal("0.5")));
        assertEquals(decimal("2.50"), afterUpdate(decimal("1.25"), "$mul", 2));
        assertEquals(decimal("0.00"), afterUpdate(null, "$mul", decimal("1.50")));
        assertEquals(2147483648L, afterUpdate(2147483647, "$inc", 1));
    }

    @Test
    void integerOverflowInAnUpdateIsAnErrorAndKeepsTheValue() {
        for (final String operator : List.of("$inc", "$mul")) {
            assertThrows(MongoException.class, () -> afterUpdate(9000000000L, operator, Long.MAX_VALUE));
            assertEquals(9000000000L, items.find().first().get("v"));
        }
    }

    @Test
    void decimalsSortByValue() {
        items.insertMany(List.of(
                new Document("_id", 1).append("v", decimal("10.5")),
                new Document("_id", 2).append("v", decimal("9.5")),
                new Document("_id", 3).append("v", 10),
                new Document("_id", 4).append("v", decimal("-1")),
                new Document("_id", 5).append("v", 9.75)));
        assertEquals(List.of(4, 2, 5, 3, 1), ids(new Document()));
    }

    @Test
    void queriesAndSortsAcceptNonFiniteAndNegativeZeroDecimals() {
        items.insertMany(List.of(
                new Document("_id", 1).append("v", Decimal128.NaN),
                new Document("_id", 2).append("v", decimal("-0")),
                new Document("_id", 3).append("v", Decimal128.POSITIVE_INFINITY),
                new Document("_id", 4).append("v", 5)));

        assertEquals(List.of(1), ids(new Document("v", Double.NaN)));
        assertEquals(List.of(2), ids(new Document("v", 0)));
        assertEquals(List.of(4, 3), ids(new Document("v", new Document("$gt", 4))));
        assertEquals(List.of(2, 4), ids(new Document("v", new Document("$lt", 6))));
        assertEquals(List.of(1, 2, 4, 3), ids(new Document()));
    }

    private Object afterUpdate(final Object value, final String operator, final Object operand) {
        items.drop();
        items.insertOne(value == null ? new Document("_id", 1) : new Document("_id", 1).append("v", value));
        items.updateOne(new Document("_id", 1), new Document(operator, new Document("v", operand)));
        return items.find().first().get("v");
    }

    private List<Integer> ids(final Document filter) {
        final List<Integer> ids = new ArrayList<>();
        for (final Document document : items.find(filter).sort(new Document("v", 1))) {
            ids.add(document.getInteger("_id"));
        }
        return ids;
    }

    private static Decimal128 decimal(final String text) {
        return Decimal128.parse(text);
    }
}
