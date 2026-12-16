package org.jongodb.benchmark.suite;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.jongodb.benchmark.app.Order;
import org.junit.jupiter.api.Test;

class OrderRepositoryCrudTest extends AbstractMongoIntegrationTest {
    @Test
    void savesAndReadsBackNestedDocument() {
        final Order saved = orders.save(order(1));

        final Order loaded = orders.findById(saved.getId()).orElseThrow();
        assertThat(loaded.getOrderNumber()).isEqualTo("ORD-00001");
        assertThat(loaded.getLines()).hasSize(2);
        assertThat(loaded.getLines().get(0).getSku()).isEqualTo("sku-1");
        assertThat(loaded.getTotalCents()).isEqualTo(saved.getTotalCents());
        assertThat(loaded.getCreatedAt()).isEqualTo(BASE_TIME.plusSeconds(60));
    }

    @Test
    void assignsDistinctIds() {
        final List<Order> saved = seedOrders(25);
        assertThat(saved).extracting(Order::getId).doesNotContainNull().doesNotHaveDuplicates();
        assertThat(orders.count()).isEqualTo(25);
    }

    @Test
    void replacesExistingDocumentOnSave() {
        final Order saved = orders.save(order(2));
        saved.setStatus("SHIPPED");
        saved.getTags().add("priority");
        orders.save(saved);

        assertThat(orders.count()).isEqualTo(1);
        final Order loaded = orders.findById(saved.getId()).orElseThrow();
        assertThat(loaded.getStatus()).isEqualTo("SHIPPED");
        assertThat(loaded.getTags()).contains("priority");
    }

    @Test
    void deletesById() {
        final List<Order> saved = seedOrders(5);
        orders.deleteById(saved.get(0).getId());

        assertThat(orders.existsById(saved.get(0).getId())).isFalse();
        assertThat(orders.count()).isEqualTo(4);
    }

    @Test
    void deletesByDerivedQuery() {
        seedOrders(40);
        assertThat(orders.deleteByStatus("CANCELLED")).isEqualTo(10);
        assertThat(orders.countByStatus("CANCELLED")).isZero();
        assertThat(orders.count()).isEqualTo(30);
    }

    @Test
    void findsAllById() {
        final List<Order> saved = seedOrders(10);
        final List<String> ids = List.of(saved.get(1).getId(), saved.get(4).getId(), saved.get(8).getId());
        assertThat(orders.findAllById(ids))
                .extracting(Order::getOrderNumber)
                .containsExactlyInAnyOrder("ORD-00001", "ORD-00004", "ORD-00008");
    }

    @Test
    void reportsExistence() {
        seedOrders(3);
        assertThat(orders.existsByOrderNumber("ORD-00002")).isTrue();
        assertThat(orders.existsByOrderNumber("ORD-99999")).isFalse();
    }

    @Test
    void returnsEmptyForMissingDocument() {
        assertThat(orders.findById("missing")).isEmpty();
        assertThat(orders.findByOrderNumber("ORD-404")).isEmpty();
    }
}
