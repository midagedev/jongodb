package org.jongodb.benchmark.suite;

import static org.assertj.core.api.Assertions.assertThat;

import org.jongodb.benchmark.app.Customer;
import org.jongodb.benchmark.app.Order;
import org.jongodb.benchmark.app.OrderLine;
import org.jongodb.benchmark.app.OrderService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class OrderUpdateTest extends AbstractMongoIntegrationTest {
    @Autowired
    OrderService service;

    @Test
    void setsAndIncrementsOneDocument() {
        seedOrders(8);
        assertThat(service.markStatus("ORD-00004", "SHIPPED")).isTrue();

        final Order updated = orders.findByOrderNumber("ORD-00004").orElseThrow();
        assertThat(updated.getStatus()).isEqualTo("SHIPPED");
        assertThat(updated.getVersion()).isEqualTo(1);
        assertThat(orders.findByOrderNumber("ORD-00005").orElseThrow().getVersion()).isZero();
    }

    @Test
    void reportsNoMatch() {
        seedOrders(3);
        assertThat(service.markStatus("ORD-40400", "SHIPPED")).isFalse();
    }

    @Test
    void updatesManyDocuments() {
        seedOrders(80);
        // customer c0 owns index 0, 10, 20, ...; NEW is index % 4 == 0 -> 0, 20, 40, 60
        assertThat(service.cancelAllFor("c0")).isEqualTo(4);
        assertThat(orders.findByCustomerIdAndStatus("c0", "NEW")).isEmpty();
        assertThat(orders.findByCustomerIdAndStatus("c0", "CANCELLED")).hasSize(4);
    }

    @Test
    void findAndModifyReturnsNewDocument() {
        seedOrders(4);
        final Order first = service.addTag("ORD-00002", "gift");
        final Order second = service.addTag("ORD-00002", "gift");

        assertThat(first.getTags()).contains("gift");
        assertThat(second.getTags()).containsOnlyOnce("gift");
        assertThat(second.getVersion()).isEqualTo(2);
    }

    @Test
    void pushesIntoArrayAndIncrementsTotal() {
        seedOrders(2);
        final long before = orders.findByOrderNumber("ORD-00001").orElseThrow().getTotalCents();
        service.addLine("ORD-00001", new OrderLine("sku-extra", 2, 750));

        final Order updated = orders.findByOrderNumber("ORD-00001").orElseThrow();
        assertThat(updated.getLines()).hasSize(3);
        assertThat(updated.getLines().get(2).getSku()).isEqualTo("sku-extra");
        assertThat(updated.getTotalCents()).isEqualTo(before + 1_500);
    }

    @Test
    void upsertInsertsThenUpdates() {
        service.upsertCustomerCredit("cust-1", "one@example.com", 500);
        service.upsertCustomerCredit("cust-1", "ignored@example.com", 250);

        final Customer customer = customers.findById("cust-1").orElseThrow();
        assertThat(customer.getEmail()).isEqualTo("one@example.com");
        assertThat(customer.getTier()).isEqualTo("STANDARD");
        assertThat(customer.getCreditCents()).isEqualTo(750);
        assertThat(customers.count()).isEqualTo(1);
    }
}
