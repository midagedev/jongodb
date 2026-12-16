package org.jongodb.benchmark.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import com.mongodb.bulk.BulkWriteResult;
import java.util.List;
import org.jongodb.benchmark.app.Order;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Update;

class BulkWorkloadTest extends AbstractMongoIntegrationTest {
    @Autowired
    MongoTemplate template;

    @Test
    void insertsTwoThousandDocumentsAndPagesThroughThem() {
        seedOrders(2_000);
        assertThat(orders.count()).isEqualTo(2_000);

        int seen = 0;
        Page<Order> page = orders.findAll(PageRequest.of(0, 250, Sort.by("orderNumber")));
        while (true) {
            seen += page.getNumberOfElements();
            if (!page.hasNext()) {
                break;
            }
            page = orders.findAll(page.nextPageable());
        }
        assertThat(seen).isEqualTo(2_000);
    }

    @Test
    void runsMixedBulkWrite() {
        seedOrders(100);
        final BulkOperations bulk = template.bulkOps(BulkOperations.BulkMode.ORDERED, Order.class);
        bulk.insert(List.of(order(1_000), order(1_001)));
        bulk.updateMulti(query(where("status").is("NEW")), new Update().set("status", "PAID"));
        bulk.remove(query(where("status").is("CANCELLED")));
        final BulkWriteResult result = bulk.execute();

        assertThat(result.getInsertedCount()).isEqualTo(2);
        // order(1_000) is NEW when the update runs, so it is modified together with the 25 seeded ones.
        assertThat(result.getModifiedCount()).isEqualTo(26);
        assertThat(result.getDeletedCount()).isEqualTo(25);
        assertThat(orders.countByStatus("NEW")).isZero();
        assertThat(orders.count()).isEqualTo(77);
    }

    @Test
    void readsOneHundredDocumentsOneByOne() {
        final List<Order> saved = seedOrders(100);
        for (final Order order : saved) {
            assertThat(orders.findById(order.getId())).isPresent();
        }
    }

    @Test
    void updatesOneHundredDocumentsOneByOne() {
        final List<Order> saved = seedOrders(100);
        for (final Order order : saved) {
            order.setStatus("ARCHIVED");
            orders.save(order);
        }
        assertThat(orders.countByStatus("ARCHIVED")).isEqualTo(100);
    }
}
