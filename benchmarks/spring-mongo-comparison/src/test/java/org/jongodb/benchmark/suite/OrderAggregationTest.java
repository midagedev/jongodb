package org.jongodb.benchmark.suite;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.jongodb.benchmark.app.Order;
import org.jongodb.benchmark.app.OrderService;
import org.jongodb.benchmark.app.OrderService.CustomerRevenue;
import org.jongodb.benchmark.app.OrderService.SkuQuantity;
import org.jongodb.benchmark.app.OrderService.StatusCount;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class OrderAggregationTest extends AbstractMongoIntegrationTest {
    @Autowired
    OrderService service;

    private List<Order> seeded;

    @BeforeEach
    void seed() {
        seeded = seedOrders(300);
    }

    @Test
    void groupsRevenueByCustomer() {
        final Map<String, Long> expected = seeded.stream()
                .filter(o -> o.getStatus().equals("PAID"))
                .collect(Collectors.groupingBy(Order::getCustomerId, Collectors.summingLong(Order::getTotalCents)));

        final List<CustomerRevenue> top = service.revenueByCustomer("PAID", 3);

        assertThat(top).hasSize(3);
        assertThat(top).isSortedAccordingTo((a, b) -> Long.compare(b.revenueCents(), a.revenueCents()));
        assertThat(top).allSatisfy(row -> assertThat(row.revenueCents()).isEqualTo(expected.get(row.customerId())));
        assertThat(top.get(0).revenueCents())
                .isEqualTo(expected.values().stream().mapToLong(Long::longValue).max().orElseThrow());
    }

    @Test
    void unwindsAndGroupsNestedArray() {
        final Map<String, Long> expected = seeded.stream()
                .flatMap(o -> o.getLines().stream())
                .collect(Collectors.groupingBy(line -> line.getSku(), Collectors.summingLong(line -> line.getQuantity())));

        final List<SkuQuantity> rows = service.quantityBySku();

        assertThat(rows).hasSize(7);
        assertThat(rows).allSatisfy(row -> assertThat(row.quantity()).isEqualTo(expected.get(row.sku())));
    }

    @Test
    void countsAndAveragesByStatus() {
        final List<StatusCount> rows = service.countByStatus();

        assertThat(rows).extracting(StatusCount::status).containsExactly("CANCELLED", "NEW", "PAID", "SHIPPED");
        assertThat(rows).allSatisfy(row -> assertThat(row.count()).isEqualTo(75));
        final double expectedNewAverage = seeded.stream()
                .filter(o -> o.getStatus().equals("NEW"))
                .mapToLong(Order::getTotalCents)
                .average()
                .orElseThrow();
        assertThat(rows.get(1).averageCents()).isEqualTo(expectedNewAverage);
    }

    @Test
    void returnsNoRowsForUnmatchedStatus() {
        assertThat(service.revenueByCustomer("REFUNDED", 5)).isEmpty();
    }
}
