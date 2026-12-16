package org.jongodb.benchmark.suite;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.jongodb.benchmark.app.BenchApplication;
import org.jongodb.benchmark.app.CustomerRepository;
import org.jongodb.benchmark.app.Order;
import org.jongodb.benchmark.app.OrderLine;
import org.jongodb.benchmark.app.OrderRepository;
import org.jongodb.benchmark.harness.MongoBackend;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Base class shared by every test class, so Spring builds one application context for the suite.
 * The backend is the only thing that changes between the two measured configurations.
 */
@SpringBootTest(classes = BenchApplication.class)
abstract class AbstractMongoIntegrationTest {
    static final Instant BASE_TIME = Instant.parse("2026-01-01T00:00:00Z");
    static final String[] STATUSES = {"NEW", "PAID", "SHIPPED", "CANCELLED"};

    @Autowired
    OrderRepository orders;

    @Autowired
    CustomerRepository customers;

    @DynamicPropertySource
    static void mongoProperties(final DynamicPropertyRegistry registry) {
        MongoBackend.current().register(registry);
    }

    @BeforeEach
    void cleanCollections() {
        orders.deleteAll();
        customers.deleteAll();
    }

    static Order order(final int index) {
        return new Order(
                "ORD-%05d".formatted(index),
                "c" + (index % 10),
                STATUSES[index % STATUSES.length],
                BASE_TIME.plusSeconds(index * 60L),
                List.of(
                        new OrderLine("sku-" + (index % 7), 1 + index % 3, 1_000L + index * 10L),
                        new OrderLine("sku-" + ((index + 3) % 7), 1, 500L)),
                List.of("t" + (index % 3), index % 2 == 0 ? "even" : "odd"));
    }

    List<Order> seedOrders(final int count) {
        final List<Order> batch = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            batch.add(order(i));
        }
        return orders.saveAll(batch);
    }
}
